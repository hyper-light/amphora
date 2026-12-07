//! Tier-1 copy-and-patch execution of scan kernels (P2-9.1, design item 9.1; Xu & Kjolstad,
//! "Copy-and-Patch Compilation", OOPSLA 2021).
//!
//! A `KernelPlan` is a typed, single-assignment list of column operations over a batch, with an
//! optional fused filter-and-aggregate. Tier 0 interprets it in safe Rust and is the reference.
//! Tier 1 stitches one pre-assembled machine-code stencil per operation straight into a code
//! arena slot (`jit_mem`) and patches each stencil's holes with the operation's operands; no
//! compiler runs at run time and nothing is allocated per stitch.
//!
//! Tier 1 runs only what can't differ from Tier 0: an integer overflow (64-bit or PG 32-bit
//! `int4`), a non-`i32` input to an `int4` op, a zero divisor, a NaN or infinite or underflowed
//! real result, and an unordered comparison make the kernel stop and report (`deopts`), and Tier 0
//! runs the batch again from its inputs, which no operation overwrites. The dialects' differences
//! (PostgreSQL's 22003/22012 errors and NaN ordering against SQLite's promotion to real and NULL)
//! therefore live in Tier 0 alone.
//!
//! The stencils are assembled as relocation-free ELF objects from `a64_neon.s` (37 4-wide
//! AdvSIMD/NEON + scalar-tail tables) and `x64.s` (22 SysV AMD64 tables). Both `aarch64`
//! (macOS/Linux/Windows) and `x86_64` (Linux/Windows, invoked through `extern "sysv64"` in
//! `jit_mem`) run native Tier-1 stencils; targets without a `jit_mem` backend stay on portable
//! 4-wide SIMD Tier 0.

use crate::vdbe::jit_mem::{CodeArena, CodeArenaError, EpochSlotGuard, ExecPolicy, SlotTicket};
use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering as AtomicOrdering};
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
    /// The ISA this process runs stitched code on.
    ///
    /// - `aarch64` (macOS, Linux, Windows): 4-wide NEON stencils obeying AAPCS64 (only caller-saved
    ///   `x0..x17` and `v0..v7, v16..v27`; platform register `x18` and callee-saved `x19..x30`,
    ///   `v8..v15` are never touched).
    /// - `x86_64` on Linux and Windows: SysV AMD64 stencils (`rdi = *mut KernelFrame`, saving
    ///   `rbx, r12, r13, r14`, preserving `rbp, r15, rsp, rdi`, touching only `xmm0..xmm1`, and
    ///   never accessing below `rsp` / zero red-zone use). `jit_mem` invokes them through
    ///   `extern "sysv64"` on both Linux and Windows x64, so LLVM saves/restores the Win64
    ///   callee-saved registers (`rsi`, `rdi`, `xmm6..xmm15`) at the call boundary.
    /// - Other targets (including `x86_64-apple-darwin`, which has no `jit_mem` backend): `None`.
    pub fn native() -> Option<Isa> {
        if cfg!(target_arch = "aarch64") {
            Some(Isa::Aarch64)
        } else if cfg!(all(
            target_arch = "x86_64",
            any(target_os = "linux", target_os = "windows")
        )) {
            Some(Isa::X86_64)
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

#[derive(Clone, Copy)]
struct CmpStencils {
    eq: StencilMeta,
    ne: StencilMeta,
    lt: StencilMeta,
    le: StencilMeta,
    gt: StencilMeta,
    ge: StencilMeta,
}

impl CmpStencils {
    fn get(&self, op: CmpOp) -> &StencilMeta {
        match op {
            CmpOp::Eq => &self.eq,
            CmpOp::Ne => &self.ne,
            CmpOp::Lt => &self.lt,
            CmpOp::Le => &self.le,
            CmpOp::Gt => &self.gt,
            CmpOp::Ge => &self.ge,
        }
    }
}

struct StencilSet {
    imm: StencilMeta,
    iadd: StencilMeta,
    isub: StencilMeta,
    imul: StencilMeta,
    idiv: StencilMeta,
    i4add: StencilMeta,
    i4sub: StencilMeta,
    i4mul: StencilMeta,
    i4div: StencilMeta,
    fadd: StencilMeta,
    fsub: StencilMeta,
    fmul: StencilMeta,
    fdiv: StencilMeta,
    icmp: CmpStencils,
    i4cmp: CmpStencils,
    fcmp: CmpStencils,
    ineg: StencilMeta,
    i4neg: StencilMeta,
    fneg: StencilMeta,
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
    i4add: A64_I4ADD,
    i4sub: A64_I4SUB,
    i4mul: A64_I4MUL,
    i4div: A64_I4DIV,
    fadd: A64_FADD,
    fsub: A64_FSUB,
    fmul: A64_FMUL,
    fdiv: A64_FDIV,
    icmp: CmpStencils {
        eq: A64_ICMP_EQ,
        ne: A64_ICMP_NE,
        lt: A64_ICMP_LT,
        le: A64_ICMP_LE,
        gt: A64_ICMP_GT,
        ge: A64_ICMP_GE,
    },
    i4cmp: CmpStencils {
        eq: A64_I4CMP_EQ,
        ne: A64_I4CMP_NE,
        lt: A64_I4CMP_LT,
        le: A64_I4CMP_LE,
        gt: A64_I4CMP_GT,
        ge: A64_I4CMP_GE,
    },
    fcmp: CmpStencils {
        eq: A64_FCMP_EQ,
        ne: A64_FCMP_NE,
        lt: A64_FCMP_LT,
        le: A64_FCMP_LE,
        gt: A64_FCMP_GT,
        ge: A64_FCMP_GE,
    },
    ineg: A64_INEG,
    i4neg: A64_I4NEG,
    fneg: A64_FNEG,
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
    i4add: X64_I4ADD,
    i4sub: X64_I4SUB,
    i4mul: X64_I4MUL,
    i4div: X64_I4DIV,
    fadd: X64_FADD,
    fsub: X64_FSUB,
    fmul: X64_FMUL,
    fdiv: X64_FDIV,
    icmp: CmpStencils {
        eq: X64_ICMP,
        ne: X64_ICMP,
        lt: X64_ICMP,
        le: X64_ICMP,
        gt: X64_ICMP,
        ge: X64_ICMP,
    },
    i4cmp: CmpStencils {
        eq: X64_I4CMP,
        ne: X64_I4CMP,
        lt: X64_I4CMP,
        le: X64_I4CMP,
        gt: X64_I4CMP,
        ge: X64_I4CMP,
    },
    fcmp: CmpStencils {
        eq: X64_FCMP,
        ne: X64_FCMP,
        lt: X64_FCMP,
        le: X64_FCMP,
        gt: X64_FCMP,
        ge: X64_FCMP,
    },
    ineg: X64_INEG,
    i4neg: X64_I4NEG,
    fneg: X64_FNEG,
    and: X64_AND,
    agg: X64_AGG,
    ret: X64_RET,
};

const A64_IMM: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x0e, 0x00,
        0x80, 0xd2, 0x0e, 0x00, 0xa0, 0xf2, 0x0e, 0x00, 0xc0, 0xf2, 0x0e, 0x00, 0xe0, 0xf2, 0xc0,
        0x0d, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0xec, 0x03, 0x06, 0xaa,
        0x9f, 0x00, 0x05, 0xeb, 0xa2, 0x00, 0x00, 0x54, 0x80, 0x01, 0x81, 0xac, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xfb, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xa2, 0x00,
        0x00, 0x54, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xfb,
        0xff, 0xff, 0x17,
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
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x05, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x02,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x84, 0xe2, 0x4e, 0x25, 0x84, 0xe3, 0x4e, 0x90, 0x1c, 0x20, 0x6e,
        0x91, 0x1c, 0x22, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0xb2, 0x1c, 0x21, 0x6e, 0xb3, 0x1c, 0x23,
        0x6e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0xf8, 0xb7, 0xce, 0x0c, 0x04, 0x8b, 0xc4,
        0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe5, 0xff, 0xff, 0x17,
        0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfc, 0xff, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8e, 0x01, 0x0d, 0xab, 0xc6, 0x01, 0x00, 0x54, 0xce,
        0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17,
        0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03,
        0x03, 0xaa, 0xea, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04,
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
const A64_ISUB: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x05, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x02,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x84, 0xe2, 0x6e, 0x25, 0x84, 0xe3, 0x6e, 0x10, 0x1c, 0x22, 0x6e,
        0x11, 0x1c, 0x24, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x32, 0x1c, 0x23, 0x6e, 0x33, 0x1c, 0x25,
        0x6e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0xf8, 0xb7, 0xce, 0x0c, 0x04, 0x8b, 0xc4,
        0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe5, 0xff, 0xff, 0x17,
        0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfc, 0xff, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8e, 0x01, 0x0d, 0xeb, 0xc6, 0x01, 0x00, 0x54, 0xce,
        0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17,
        0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00,
        0x91, 0xee, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03,
        0x03, 0xaa, 0xea, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04,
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
const A64_I4ADD: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x08, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x04, 0x84, 0xe2, 0x4e, 0x25, 0x84, 0xe3, 0x4e, 0x94, 0x28, 0xa1, 0x0e,
        0x94, 0xa6, 0x20, 0x0f, 0x94, 0x1e, 0x24, 0x6e, 0xb5, 0x28, 0xa1, 0x0e, 0xb5, 0xa6, 0x20,
        0x0f, 0xb5, 0x1e, 0x25, 0x6e, 0x94, 0x1e, 0xb5, 0x4e, 0x10, 0x1e, 0xb4, 0x4e, 0x11, 0x42,
        0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0x00, 0xb5, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xd5, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfa, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x0f, 0x02,
        0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f,
        0x01, 0x0f, 0xeb, 0x81, 0x02, 0x00, 0x54, 0xb0, 0x7d, 0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb,
        0x21, 0x02, 0x00, 0x54, 0x8e, 0x01, 0x0d, 0x2b, 0xe6, 0x01, 0x00, 0x54, 0xce, 0x7d, 0x40,
        0x93, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff,
        0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84,
        0x04, 0x00, 0x91, 0xe7, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54,
        0xe1, 0x03, 0x03, 0xaa, 0xe3, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00,
        0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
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
const A64_I4SUB: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x08, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x04, 0x84, 0xe2, 0x6e, 0x25, 0x84, 0xe3, 0x6e, 0x94, 0x28, 0xa1, 0x0e,
        0x94, 0xa6, 0x20, 0x0f, 0x94, 0x1e, 0x24, 0x6e, 0xb5, 0x28, 0xa1, 0x0e, 0xb5, 0xa6, 0x20,
        0x0f, 0xb5, 0x1e, 0x25, 0x6e, 0x94, 0x1e, 0xb5, 0x4e, 0x10, 0x1e, 0xb4, 0x4e, 0x11, 0x42,
        0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0x00, 0xb5, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xd5, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfa, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x0f, 0x02,
        0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f,
        0x01, 0x0f, 0xeb, 0x81, 0x02, 0x00, 0x54, 0xb0, 0x7d, 0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb,
        0x21, 0x02, 0x00, 0x54, 0x8e, 0x01, 0x0d, 0x6b, 0xe6, 0x01, 0x00, 0x54, 0xce, 0x7d, 0x40,
        0x93, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff,
        0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84,
        0x04, 0x00, 0x91, 0xe7, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54,
        0xe1, 0x03, 0x03, 0xaa, 0xe3, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00,
        0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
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
const A64_I4MUL: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x08, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x18, 0x28, 0xa1, 0x0e, 0x10, 0xa7, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x39, 0x28, 0xa1, 0x0e, 0x31, 0xa7, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x5a, 0x28, 0xa1, 0x0e, 0x52, 0xa7, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x7b, 0x28,
        0xa1, 0x0e, 0x73, 0xa7, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x04, 0xc3, 0xba, 0x0e, 0x25, 0xc3, 0xbb, 0x0e, 0x94, 0x28, 0xa1, 0x0e,
        0x94, 0xa6, 0x20, 0x0f, 0x94, 0x1e, 0x24, 0x6e, 0xb5, 0x28, 0xa1, 0x0e, 0xb5, 0xa6, 0x20,
        0x0f, 0xb5, 0x1e, 0x25, 0x6e, 0x94, 0x1e, 0xb5, 0x4e, 0x10, 0x1e, 0xb4, 0x4e, 0x11, 0x42,
        0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0x00, 0xb5, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xd5, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfa, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x02,
        0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f,
        0x01, 0x0f, 0xeb, 0xa1, 0x02, 0x00, 0x54, 0xb0, 0x7d, 0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb,
        0x41, 0x02, 0x00, 0x54, 0x8e, 0x7d, 0x2d, 0x9b, 0xcf, 0x7d, 0x40, 0x93, 0xdf, 0x01, 0x0f,
        0xeb, 0xc1, 0x01, 0x00, 0x54, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xeb, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1,
        0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe6, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb,
        0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe2, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80,
        0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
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
const A64_I4DIV: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x9f, 0x00, 0x03, 0xeb, 0x42, 0x04, 0x00, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0xaf, 0x02, 0x00, 0x35, 0x0c, 0x79,
        0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0xa1,
        0x02, 0x00, 0x54, 0xb0, 0x7d, 0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x41, 0x02, 0x00, 0x54,
        0x2d, 0x02, 0x00, 0x34, 0xbf, 0x05, 0x00, 0x31, 0x81, 0x00, 0x00, 0x54, 0x11, 0x00, 0xb0,
        0x52, 0x9f, 0x01, 0x11, 0x6b, 0x80, 0x01, 0x00, 0x54, 0x8e, 0x0d, 0xcd, 0x1a, 0xce, 0x7d,
        0x40, 0x93, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe7,
        0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38,
        0x84, 0x04, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00,
        0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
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
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x0e, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e,
        0x92, 0x9f, 0x00, 0x05, 0xeb, 0x02, 0x06, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69,
        0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x02, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d,
        0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2, 0x0d, 0x40, 0xad, 0x04, 0xd4, 0x62, 0x4e,
        0x25, 0xd4, 0x63, 0x4e, 0x90, 0xf8, 0xe0, 0x4e, 0xb1, 0xf8, 0xe0, 0x4e, 0xf0, 0xe4, 0xf0,
        0x6e, 0xf1, 0xe4, 0xf1, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05, 0x00, 0xb1, 0xc1, 0x00, 0x00, 0x54, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xe6, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x62, 0xfc, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x6f, 0x01,
        0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02, 0x28, 0x61, 0x1e, 0x43,
        0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0xc2, 0x01, 0x00, 0x54, 0xc2, 0x78, 0x24, 0xfc,
        0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24,
        0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff,
        0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe8,
        0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9,
        0xc0, 0x03, 0x5f, 0xd6,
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
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x0e, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e,
        0x92, 0x9f, 0x00, 0x05, 0xeb, 0x02, 0x06, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69,
        0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x02, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d,
        0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2, 0x0d, 0x40, 0xad, 0x04, 0xd4, 0xe2, 0x4e,
        0x25, 0xd4, 0xe3, 0x4e, 0x90, 0xf8, 0xe0, 0x4e, 0xb1, 0xf8, 0xe0, 0x4e, 0xf0, 0xe4, 0xf0,
        0x6e, 0xf1, 0xe4, 0xf1, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05, 0x00, 0xb1, 0xc1, 0x00, 0x00, 0x54, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xe6, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x62, 0xfc, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x6f, 0x01,
        0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02, 0x38, 0x61, 0x1e, 0x43,
        0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0xc2, 0x01, 0x00, 0x54, 0xc2, 0x78, 0x24, 0xfc,
        0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24,
        0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff,
        0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe8,
        0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9,
        0xc0, 0x03, 0x5f, 0xd6,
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
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x0e, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e,
        0x92, 0x9f, 0x00, 0x05, 0xeb, 0x42, 0x08, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69,
        0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x04, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d,
        0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2, 0x0d, 0x40, 0xad, 0x04, 0xdc, 0x62, 0x6e,
        0x25, 0xdc, 0x63, 0x6e, 0x90, 0xf8, 0xe0, 0x4e, 0xb1, 0xf8, 0xe0, 0x4e, 0xf0, 0xe4, 0xf0,
        0x6e, 0xf1, 0xe4, 0xf1, 0x6e, 0x92, 0xd8, 0xe0, 0x4e, 0x14, 0xd8, 0xe0, 0x4e, 0x55, 0xd8,
        0xe0, 0x4e, 0x94, 0x1e, 0xb5, 0x4e, 0x52, 0x1e, 0x74, 0x4e, 0x10, 0x1e, 0x72, 0x4e, 0xb3,
        0xd8, 0xe0, 0x4e, 0x34, 0xd8, 0xe0, 0x4e, 0x75, 0xd8, 0xe0, 0x4e, 0x94, 0x1e, 0xb5, 0x4e,
        0x73, 0x1e, 0x74, 0x4e, 0x31, 0x1e, 0x73, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x11, 0x42, 0x10,
        0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05, 0x00, 0xb1, 0xc1, 0x00,
        0x00, 0x54, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84,
        0x10, 0x00, 0x91, 0xda, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb,
        0xe2, 0xfa, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10,
        0x2a, 0x2f, 0x02, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x02, 0x08,
        0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e, 0x82, 0x02, 0x00, 0x54, 0x48,
        0x20, 0x60, 0x1e, 0xa1, 0x00, 0x00, 0x54, 0x08, 0x20, 0x60, 0x1e, 0x60, 0x00, 0x00, 0x54,
        0x28, 0x20, 0x60, 0x1e, 0xc1, 0x01, 0x00, 0x54, 0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xeb, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe6, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe2, 0xff, 0xff, 0x17,
        0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f,
        0xd6,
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
        0x11, 0xfe, 0xef, 0xd2, 0x27, 0x0e, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e,
        0x92, 0x9f, 0x00, 0x05, 0xeb, 0xa2, 0x08, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69,
        0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xaf, 0x04, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d,
        0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2, 0x0d, 0x40, 0xad, 0x50, 0xd8, 0xe0, 0x4e,
        0x71, 0xd8, 0xe0, 0x4e, 0x10, 0x1e, 0xb1, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x0f, 0x02, 0x66, 0x9e, 0x4f, 0x03, 0x00, 0xb5, 0x04, 0xfc, 0x62, 0x6e, 0x25, 0xfc,
        0x63, 0x6e, 0x90, 0xf8, 0xe0, 0x4e, 0xb1, 0xf8, 0xe0, 0x4e, 0xf0, 0xe4, 0xf0, 0x6e, 0xf1,
        0xe4, 0xf1, 0x6e, 0x92, 0xd8, 0xe0, 0x4e, 0x14, 0xd8, 0xe0, 0x4e, 0x52, 0x1e, 0x74, 0x4e,
        0x10, 0x1e, 0x72, 0x4e, 0xb3, 0xd8, 0xe0, 0x4e, 0x34, 0xd8, 0xe0, 0x4e, 0x73, 0x1e, 0x74,
        0x4e, 0x31, 0x1e, 0x73, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05, 0x00, 0xb1, 0xc1, 0x00, 0x00, 0x54, 0xce,
        0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91,
        0xd7, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x82, 0xfa, 0xff,
        0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x02,
        0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x28, 0x20, 0x60, 0x1e, 0xc0,
        0x02, 0x00, 0x54, 0x02, 0x18, 0x61, 0x1e, 0x43, 0xc0, 0x60, 0x1e, 0x60, 0x20, 0x67, 0x1e,
        0x42, 0x02, 0x00, 0x54, 0x48, 0x20, 0x60, 0x1e, 0x61, 0x00, 0x00, 0x54, 0x08, 0x20, 0x60,
        0x1e, 0xc1, 0x01, 0x00, 0x54, 0xc2, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xeb, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1,
        0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe6, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb,
        0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe2, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80,
        0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f, 0xd6,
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
const A64_ICMP_EQ: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x8c, 0xe2, 0x6e, 0x25, 0x8c, 0xe3, 0x6e, 0x84, 0x04, 0x41, 0x6f,
        0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00,
        0x01, 0xeb, 0x62, 0xfd, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef,
        0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8,
        0x9f, 0x01, 0x0d, 0xeb, 0xee, 0x17, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_ICMP_NE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x02, 0x05, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x0f, 0x02,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x8c, 0xe2, 0x6e, 0x25, 0x8c, 0xe3, 0x6e, 0x84, 0x58, 0x20, 0x6e,
        0xa5, 0x58, 0x20, 0x6e, 0x84, 0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04,
        0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xec, 0xff,
        0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x22, 0xfd, 0xff, 0x54, 0x2f,
        0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35,
        0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x9f, 0x01, 0x0d, 0xeb, 0xee, 0x07, 0x9f,
        0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff,
        0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84,
        0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54,
        0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_ICMP_LT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x44, 0x34, 0xe0, 0x4e, 0x65, 0x34, 0xe1, 0x4e, 0x84, 0x04, 0x41, 0x6f,
        0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00,
        0x01, 0xeb, 0x62, 0xfd, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef,
        0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8,
        0x9f, 0x01, 0x0d, 0xeb, 0xee, 0xa7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_ICMP_LE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x44, 0x3c, 0xe0, 0x4e, 0x65, 0x3c, 0xe1, 0x4e, 0x84, 0x04, 0x41, 0x6f,
        0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00,
        0x01, 0xeb, 0x62, 0xfd, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef,
        0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8,
        0x9f, 0x01, 0x0d, 0xeb, 0xee, 0xc7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_ICMP_GT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x34, 0xe2, 0x4e, 0x25, 0x34, 0xe3, 0x4e, 0x84, 0x04, 0x41, 0x6f,
        0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00,
        0x01, 0xeb, 0x62, 0xfd, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef,
        0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8,
        0x9f, 0x01, 0x0d, 0xeb, 0xee, 0xd7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_ICMP_GE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xcf, 0x01,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x04, 0x3c, 0xe2, 0x4e, 0x25, 0x3c, 0xe3, 0x4e, 0x84, 0x04, 0x41, 0x6f,
        0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24,
        0xb8, 0x84, 0x10, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00,
        0x01, 0xeb, 0x62, 0xfd, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef,
        0x01, 0x10, 0x2a, 0x2f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8,
        0x9f, 0x01, 0x0d, 0xeb, 0xee, 0xb7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf3, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xee, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xea, 0xff, 0xff, 0x17,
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
const A64_I4CMP_EQ: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x07, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x4f, 0x01, 0x00, 0xb5, 0x04, 0x8c, 0xe2, 0x6e, 0x25, 0x8c, 0xe3, 0x6e, 0x84, 0x04, 0x41,
        0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68,
        0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xdb, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f,
        0x00, 0x01, 0xeb, 0x02, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38,
        0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d,
        0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01, 0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee,
        0x17, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
const A64_I4CMP_NE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x22, 0x08, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x6f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x8f, 0x01, 0x00, 0xb5, 0x04, 0x8c, 0xe2, 0x6e, 0x25, 0x8c, 0xe3, 0x6e, 0x84, 0x58, 0x20,
        0x6e, 0xa5, 0x58, 0x20, 0x6e, 0x84, 0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c,
        0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xd9,
        0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0xc2, 0xfa, 0xff, 0x54,
        0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00,
        0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01,
        0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d, 0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01,
        0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee, 0x07, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8,
        0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24,
        0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff,
        0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4,
        0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9,
        0xc0, 0x03, 0x5f, 0xd6,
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
const A64_I4CMP_LT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x07, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x4f, 0x01, 0x00, 0xb5, 0x44, 0x34, 0xe0, 0x4e, 0x65, 0x34, 0xe1, 0x4e, 0x84, 0x04, 0x41,
        0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68,
        0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xdb, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f,
        0x00, 0x01, 0xeb, 0x02, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38,
        0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d,
        0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01, 0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee,
        0xa7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
const A64_I4CMP_LE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x07, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x4f, 0x01, 0x00, 0xb5, 0x44, 0x3c, 0xe0, 0x4e, 0x65, 0x3c, 0xe1, 0x4e, 0x84, 0x04, 0x41,
        0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68,
        0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xdb, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f,
        0x00, 0x01, 0xeb, 0x02, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38,
        0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d,
        0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01, 0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee,
        0xc7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
const A64_I4CMP_GT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x07, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x4f, 0x01, 0x00, 0xb5, 0x04, 0x34, 0xe2, 0x4e, 0x25, 0x34, 0xe3, 0x4e, 0x84, 0x04, 0x41,
        0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68,
        0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xdb, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f,
        0x00, 0x01, 0xeb, 0x02, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38,
        0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d,
        0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01, 0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee,
        0xd7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
const A64_I4CMP_GE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xe2, 0x07, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x2f, 0x04,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e,
        0x31, 0x28, 0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1,
        0x4e, 0x52, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f, 0x52, 0x1e, 0x22, 0x6e, 0x73, 0x28,
        0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x23, 0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10,
        0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e,
        0x4f, 0x01, 0x00, 0xb5, 0x04, 0x3c, 0xe2, 0x4e, 0x25, 0x3c, 0xe3, 0x4e, 0x84, 0x04, 0x41,
        0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68,
        0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xdb, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f,
        0x00, 0x01, 0xeb, 0x02, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38,
        0xef, 0x01, 0x10, 0x2a, 0xef, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01, 0x0f, 0xeb, 0x61, 0x02, 0x00, 0x54, 0xb0, 0x7d,
        0x40, 0x93, 0xbf, 0x01, 0x10, 0xeb, 0x01, 0x02, 0x00, 0x54, 0x9f, 0x01, 0x0d, 0x6b, 0xee,
        0xb7, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xed, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xe8, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe4, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
const A64_FCMP_EQ: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x62, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x41, 0x01, 0x00, 0x54, 0x04, 0xe4, 0x62, 0x4e, 0x25, 0xe4, 0x63, 0x4e, 0x84,
        0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad,
        0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00,
        0x91, 0x9f, 0x00, 0x01, 0xeb, 0xe2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69,
        0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41,
        0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0xe6, 0x01, 0x00, 0x54, 0xee, 0x17, 0x9f, 0x9a,
        0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1,
        0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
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
const A64_FCMP_NE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xa2, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x8f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x81, 0x01, 0x00, 0x54, 0x04, 0xe4, 0x62, 0x4e, 0x25, 0xe4, 0x63, 0x4e, 0x84,
        0x58, 0x20, 0x6e, 0xa5, 0x58, 0x20, 0x6e, 0x84, 0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f,
        0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00,
        0x91, 0xe0, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0xa2, 0xfb,
        0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f,
        0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41, 0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e,
        0xe6, 0x01, 0x00, 0x54, 0xee, 0x07, 0x9f, 0x9a, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00,
        0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f,
        0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17,
        0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03, 0x5f,
        0xd6,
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
const A64_FCMP_LT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x62, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x41, 0x01, 0x00, 0x54, 0x44, 0xe4, 0xe0, 0x6e, 0x65, 0xe4, 0xe1, 0x6e, 0x84,
        0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad,
        0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00,
        0x91, 0x9f, 0x00, 0x01, 0xeb, 0xe2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69,
        0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41,
        0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0xe6, 0x01, 0x00, 0x54, 0xee, 0xa7, 0x9f, 0x9a,
        0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1,
        0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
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
const A64_FCMP_LE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x62, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x41, 0x01, 0x00, 0x54, 0x44, 0xe4, 0x60, 0x6e, 0x65, 0xe4, 0x61, 0x6e, 0x84,
        0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad,
        0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00,
        0x91, 0x9f, 0x00, 0x01, 0xeb, 0xe2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69,
        0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41,
        0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0xe6, 0x01, 0x00, 0x54, 0xee, 0xc7, 0x9f, 0x9a,
        0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1,
        0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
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
const A64_FCMP_GT: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x62, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x41, 0x01, 0x00, 0x54, 0x04, 0xe4, 0xe2, 0x6e, 0x25, 0xe4, 0xe3, 0x6e, 0x84,
        0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad,
        0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00,
        0x91, 0x9f, 0x00, 0x01, 0xeb, 0xe2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69,
        0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41,
        0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0xe6, 0x01, 0x00, 0x54, 0xee, 0xd7, 0x9f, 0x9a,
        0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1,
        0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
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
const A64_FCMP_GE: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x62, 0x06, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x03,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x52, 0xe4, 0x62, 0x4e,
        0x73, 0xe4, 0x63, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x52, 0x1e, 0x33, 0x4e, 0x10, 0x1e, 0x32,
        0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05,
        0x00, 0xb1, 0x41, 0x01, 0x00, 0x54, 0x04, 0xe4, 0x62, 0x6e, 0x25, 0xe4, 0x63, 0x6e, 0x84,
        0x04, 0x41, 0x6f, 0xa5, 0x04, 0x41, 0x6f, 0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad,
        0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe2, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00,
        0x91, 0x9f, 0x00, 0x01, 0xeb, 0xe2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x70, 0x69,
        0x64, 0x38, 0xef, 0x01, 0x10, 0x2a, 0x4f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x41,
        0x79, 0x64, 0xfc, 0x00, 0x20, 0x61, 0x1e, 0xe6, 0x01, 0x00, 0x54, 0xee, 0xb7, 0x9f, 0x9a,
        0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf2, 0xff, 0xff,
        0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04,
        0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1,
        0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9,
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
const A64_INEG: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x11,
        0x00, 0xf0, 0xd2, 0x27, 0x0e, 0x08, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92,
        0x9f, 0x00, 0x05, 0xeb, 0x82, 0x04, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x2f, 0x02, 0x00,
        0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0x10, 0x8c, 0xe7, 0x6e, 0x31, 0x8c,
        0xe7, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x0f,
        0x02, 0x66, 0x9e, 0x0f, 0x01, 0x00, 0xb5, 0x04, 0xb8, 0xe0, 0x6e, 0x25, 0xb8, 0xe0, 0x6e,
        0xce, 0x0c, 0x04, 0x8b, 0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00,
        0x91, 0xed, 0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x42, 0xfd,
        0xff, 0x54, 0x2f, 0x69, 0x64, 0x38, 0x0f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0xee,
        0x03, 0x0c, 0xeb, 0xc6, 0x01, 0x00, 0x54, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38,
        0x84, 0x04, 0x00, 0x91, 0xf6, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80,
        0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf1, 0xff, 0xff, 0x17, 0x9f, 0x00,
        0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xed, 0xff, 0xff, 0x17, 0x31,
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
    ],
};
const A64_I4NEG: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x04,
        0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0x82, 0x06, 0x00, 0x54,
        0x2f, 0x69, 0x64, 0xb8, 0xaf, 0x03, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40,
        0xad, 0x10, 0x28, 0xa1, 0x0e, 0x10, 0xa6, 0x20, 0x0f, 0x10, 0x1e, 0x20, 0x6e, 0x31, 0x28,
        0xa1, 0x0e, 0x31, 0xa6, 0x20, 0x0f, 0x31, 0x1e, 0x21, 0x6e, 0x10, 0x1e, 0xb1, 0x4e, 0x04,
        0xb8, 0xe0, 0x6e, 0x25, 0xb8, 0xe0, 0x6e, 0x92, 0x28, 0xa1, 0x0e, 0x52, 0xa6, 0x20, 0x0f,
        0x52, 0x1e, 0x24, 0x6e, 0xb3, 0x28, 0xa1, 0x0e, 0x73, 0xa6, 0x20, 0x0f, 0x73, 0x1e, 0x25,
        0x6e, 0x52, 0x1e, 0xb3, 0x4e, 0x10, 0x1e, 0xb2, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xcf, 0x00, 0x00, 0xb5, 0xce, 0x0c, 0x04, 0x8b, 0xc4,
        0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe1, 0xff, 0xff, 0x17,
        0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0xc2, 0xfb, 0xff, 0x54, 0x2f, 0x69, 0x64,
        0x38, 0x8f, 0x01, 0x00, 0x35, 0x0c, 0x79, 0x64, 0xf8, 0x8f, 0x7d, 0x40, 0x93, 0x9f, 0x01,
        0x0f, 0xeb, 0x21, 0x02, 0x00, 0x54, 0xee, 0x03, 0x0c, 0x6b, 0xe6, 0x01, 0x00, 0x54, 0xce,
        0x7d, 0x40, 0x93, 0xce, 0x78, 0x24, 0xf8, 0xff, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91,
        0xf2, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80, 0x52, 0xf1, 0x68, 0x24,
        0x38, 0x84, 0x04, 0x00, 0x91, 0xed, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0xe2, 0x00,
        0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe9, 0xff, 0xff, 0x17, 0x31, 0x00, 0x80, 0xd2, 0x11,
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
    ],
};
const A64_FNEG: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x04,
        0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x04, 0x00, 0x54,
        0x2f, 0x69, 0x64, 0xb8, 0x4f, 0x02, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40,
        0xad, 0x10, 0xe4, 0x60, 0x4e, 0x31, 0xe4, 0x61, 0x4e, 0x10, 0x1e, 0x31, 0x4e, 0x11, 0x42,
        0x10, 0x6e, 0x10, 0x1e, 0x31, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0xff, 0x05, 0x00, 0xb1, 0x01,
        0x01, 0x00, 0x54, 0x04, 0xf8, 0xe0, 0x6e, 0x25, 0xf8, 0xe0, 0x6e, 0xce, 0x0c, 0x04, 0x8b,
        0xc4, 0x15, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xec, 0xff, 0xff,
        0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0x22, 0xfd, 0xff, 0x54, 0x2f, 0x69,
        0x64, 0x38, 0x2f, 0x01, 0x00, 0x35, 0x00, 0x79, 0x64, 0xfc, 0x00, 0x20, 0x60, 0x1e, 0xe6,
        0x01, 0x00, 0x54, 0x01, 0x40, 0x61, 0x1e, 0xc1, 0x78, 0x24, 0xfc, 0xff, 0x68, 0x24, 0x38,
        0x84, 0x04, 0x00, 0x91, 0xf5, 0xff, 0xff, 0x17, 0xdf, 0x78, 0x24, 0xf8, 0x31, 0x00, 0x80,
        0x52, 0xf1, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xf0, 0xff, 0xff, 0x17, 0x9f, 0x00,
        0x03, 0xeb, 0xe2, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xec, 0xff, 0xff, 0x17, 0x31,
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
    ],
};
const A64_AND: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, 0x01, 0x20, 0x40, 0xf9, 0x02, 0x24, 0x40, 0xf9, 0x05, 0x00, 0x80,
        0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x26, 0x0c, 0x05, 0x8b, 0x47, 0x00, 0x05, 0x8b, 0x05, 0x00,
        0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x28, 0x0c, 0x05, 0x8b, 0x49, 0x00, 0x05, 0x8b, 0x05,
        0x00, 0x80, 0xd2, 0xa5, 0x7c, 0x03, 0x9b, 0x2a, 0x0c, 0x05, 0x8b, 0x4b, 0x00, 0x05, 0x8b,
        0x04, 0x00, 0x80, 0xd2, 0x65, 0xf4, 0x7e, 0x92, 0x9f, 0x00, 0x05, 0xeb, 0xc2, 0x05, 0x00,
        0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70, 0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0x8f, 0x02,
        0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b, 0x4d, 0x0d, 0x04, 0x8b, 0x80, 0x05, 0x40, 0xad, 0xa2,
        0x0d, 0x40, 0xad, 0x00, 0x98, 0xe0, 0x4e, 0x42, 0x98, 0xe0, 0x4e, 0x00, 0x1c, 0xa2, 0x4e,
        0x00, 0x58, 0x20, 0x6e, 0x00, 0x04, 0x41, 0x6f, 0x21, 0x98, 0xe0, 0x4e, 0x63, 0x98, 0xe0,
        0x4e, 0x21, 0x1c, 0xa3, 0x4e, 0x21, 0x58, 0x20, 0x6e, 0x21, 0x04, 0x41, 0x6f, 0xce, 0x0c,
        0x04, 0x8b, 0xc0, 0x05, 0x00, 0xad, 0xff, 0x68, 0x24, 0xb8, 0x84, 0x10, 0x00, 0x91, 0xe8,
        0xff, 0xff, 0x17, 0x81, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x01, 0xeb, 0xa2, 0xfc, 0xff, 0x54,
        0x2f, 0x69, 0x64, 0x38, 0x70, 0x69, 0x64, 0x38, 0x0c, 0x79, 0x64, 0xf8, 0x4d, 0x79, 0x64,
        0xf8, 0x9f, 0x01, 0x00, 0xf1, 0xf1, 0x17, 0x9f, 0x1a, 0x31, 0x02, 0x2f, 0x0a, 0xbf, 0x01,
        0x00, 0xf1, 0xee, 0x17, 0x9f, 0x1a, 0xce, 0x01, 0x30, 0x0a, 0x31, 0x02, 0x0e, 0x2a, 0xee,
        0x01, 0x10, 0x2a, 0xce, 0x01, 0x31, 0x0a, 0x2f, 0x02, 0x0e, 0x2a, 0xef, 0x01, 0x00, 0x52,
        0xcf, 0x78, 0x24, 0xf8, 0xee, 0x68, 0x24, 0x38, 0x84, 0x04, 0x00, 0x91, 0xec, 0xff, 0xff,
        0x17, 0x9f, 0x00, 0x03, 0xeb, 0x62, 0x00, 0x00, 0x54, 0xe1, 0x03, 0x03, 0xaa, 0xe8, 0xff,
        0xff, 0x17,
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
        0x05, 0x1c, 0x40, 0xf9, 0x54, 0x0c, 0x08, 0x4e, 0xb5, 0x0c, 0x08, 0x4e, 0x16, 0xe4, 0x00,
        0x6f, 0xd6, 0x00, 0x67, 0x9e, 0xd7, 0xba, 0xe0, 0x4e, 0x04, 0x00, 0x80, 0xd2, 0x6e, 0xf4,
        0x7e, 0x92, 0x9f, 0x00, 0x0e, 0xeb, 0x02, 0x09, 0x00, 0x54, 0x2f, 0x69, 0x64, 0xb8, 0x70,
        0x69, 0x64, 0xb8, 0xef, 0x01, 0x10, 0x2a, 0xaf, 0x05, 0x00, 0x35, 0x0c, 0x0d, 0x04, 0x8b,
        0x80, 0x05, 0x40, 0xad, 0x04, 0x98, 0xe0, 0x4e, 0x84, 0x58, 0x20, 0x6e, 0x25, 0x98, 0xe0,
        0x4e, 0xa5, 0x58, 0x20, 0x6e, 0x90, 0x1c, 0xa5, 0x4e, 0x11, 0x42, 0x10, 0x6e, 0x10, 0x1e,
        0xb1, 0x4e, 0x0f, 0x02, 0x66, 0x9e, 0x0f, 0x04, 0x00, 0xb4, 0x4d, 0x0d, 0x04, 0x8b, 0xa2,
        0x0d, 0x40, 0xad, 0x92, 0x84, 0xe5, 0x4e, 0x52, 0xba, 0xf1, 0x5e, 0x4f, 0x02, 0x66, 0x9e,
        0xe7, 0x00, 0x0f, 0xcb, 0x21, 0x00, 0x0f, 0xcb, 0x50, 0x1c, 0x24, 0x4e, 0x71, 0x1c, 0x25,
        0x4e, 0xd6, 0x86, 0xf0, 0x4e, 0xd6, 0x86, 0xf1, 0x4e, 0x12, 0xba, 0xe0, 0x4e, 0x33, 0xba,
        0xe0, 0x4e, 0xf7, 0x0e, 0xf2, 0x6e, 0xf7, 0x0e, 0xf3, 0x6e, 0x92, 0x36, 0xe2, 0x4e, 0x52,
        0x1e, 0x24, 0x4e, 0x52, 0x1c, 0x74, 0x6e, 0x54, 0x1e, 0xb2, 0x4e, 0x92, 0x36, 0xe3, 0x4e,
        0x52, 0x1e, 0x25, 0x4e, 0x72, 0x1c, 0x74, 0x6e, 0x54, 0x1e, 0xb2, 0x4e, 0x53, 0x34, 0xf5,
        0x4e, 0x73, 0x1e, 0x24, 0x4e, 0x53, 0x1c, 0x75, 0x6e, 0x75, 0x1e, 0xb3, 0x4e, 0x73, 0x34,
        0xf5, 0x4e, 0x73, 0x1e, 0x25, 0x4e, 0x73, 0x1c, 0x75, 0x6e, 0x75, 0x1e, 0xb3, 0x4e, 0x84,
        0x10, 0x00, 0x91, 0xcf, 0xff, 0xff, 0x17, 0x8f, 0x10, 0x00, 0x91, 0x9f, 0x00, 0x0f, 0xeb,
        0x82, 0xf9, 0xff, 0x54, 0x2c, 0x69, 0x64, 0x38, 0x2c, 0x02, 0x00, 0x35, 0x0d, 0x79, 0x64,
        0xf8, 0xed, 0x01, 0x00, 0xb4, 0xe7, 0x04, 0x00, 0x91, 0x70, 0x69, 0x64, 0x38, 0x90, 0x01,
        0x00, 0x35, 0x51, 0x79, 0x64, 0xf8, 0x21, 0x04, 0x00, 0x91, 0x10, 0xe4, 0x00, 0x6f, 0x30,
        0x02, 0x67, 0x9e, 0xd6, 0x86, 0xf0, 0x4e, 0x12, 0xba, 0xe0, 0x4e, 0xf7, 0x0e, 0xf2, 0x6e,
        0x3f, 0x02, 0x02, 0xeb, 0x22, 0xb2, 0x82, 0x9a, 0x3f, 0x02, 0x05, 0xeb, 0x25, 0xc2, 0x85,
        0x9a, 0x84, 0x04, 0x00, 0x91, 0xeb, 0xff, 0xff, 0x17, 0x9f, 0x00, 0x03, 0xeb, 0x62, 0x00,
        0x00, 0x54, 0xef, 0x03, 0x03, 0xaa, 0xe7, 0xff, 0xff, 0x17, 0xf2, 0x42, 0x17, 0x6e, 0xf7,
        0x0e, 0xf2, 0x7e, 0xef, 0x02, 0x66, 0x9e, 0xaf, 0x02, 0xf8, 0xb7, 0xd6, 0xba, 0xf1, 0x5e,
        0xc6, 0x02, 0x66, 0x9e, 0x8f, 0x02, 0x66, 0x9e, 0xff, 0x01, 0x02, 0xeb, 0xe2, 0xb1, 0x82,
        0x9a, 0x8f, 0x3e, 0x18, 0x4e, 0xff, 0x01, 0x02, 0xeb, 0xe2, 0xb1, 0x82, 0x9a, 0xaf, 0x02,
        0x66, 0x9e, 0xff, 0x01, 0x05, 0xeb, 0xe5, 0xc1, 0x85, 0x9a, 0xaf, 0x3e, 0x18, 0x4e, 0xff,
        0x01, 0x05, 0xeb, 0xe5, 0xc1, 0x85, 0x9a, 0x06, 0x0c, 0x00, 0xf9, 0x07, 0x10, 0x00, 0xf9,
        0x01, 0x14, 0x00, 0xf9, 0x02, 0x18, 0x00, 0xf9, 0x05, 0x1c, 0x00, 0xf9, 0x05, 0x00, 0x00,
        0x14, 0x31, 0x00, 0x80, 0xd2, 0x11, 0x04, 0x00, 0xf9, 0x04, 0x08, 0x00, 0xf9, 0xc0, 0x03,
        0x5f, 0xd6,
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
const X64_I4ADD: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x5f, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x2e, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0, 0x48, 0x39, 0xd0, 0x75, 0x35, 0x4d, 0x8b,
        0x34, 0xcb, 0x49, 0x63, 0xd6, 0x49, 0x39, 0xd6, 0x75, 0x29, 0x44, 0x01, 0xf0, 0x70, 0x24,
        0x48, 0x98, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1,
        0xeb, 0xc3, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x01, 0x48, 0xff, 0xc1, 0xeb, 0xb0, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48,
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
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_I4SUB: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x5f, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x2e, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0, 0x48, 0x39, 0xd0, 0x75, 0x35, 0x4d, 0x8b,
        0x34, 0xcb, 0x49, 0x63, 0xd6, 0x49, 0x39, 0xd6, 0x75, 0x29, 0x44, 0x29, 0xf0, 0x70, 0x24,
        0x48, 0x98, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1,
        0xeb, 0xc3, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x01, 0x48, 0xff, 0xc1, 0xeb, 0xb0, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48,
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
        PatchHole {
            offset: 55,
            kind: HoleKind::X64Imm32,
            operand_slot: 2,
        },
    ],
};
const X64_I4MUL: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x60, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x2f, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0, 0x48, 0x39, 0xd0, 0x75, 0x36, 0x4d, 0x8b,
        0x34, 0xcb, 0x49, 0x63, 0xd6, 0x49, 0x39, 0xd6, 0x75, 0x2a, 0x41, 0x0f, 0xaf, 0xc6, 0x70,
        0x24, 0x48, 0x98, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff,
        0xc1, 0xeb, 0xc2, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d,
        0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xaf, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00,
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
const X64_I4DIV: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x70, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x3f, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0, 0x48, 0x39, 0xd0, 0x75, 0x46, 0x4d, 0x8b,
        0x34, 0xcb, 0x49, 0x63, 0xd6, 0x49, 0x39, 0xd6, 0x75, 0x3a, 0x45, 0x85, 0xf6, 0x74, 0x35,
        0x41, 0x83, 0xfe, 0xff, 0x75, 0x07, 0x3d, 0x00, 0x00, 0x00, 0x80, 0x74, 0x28, 0x99, 0x41,
        0xf7, 0xfe, 0x48, 0x98, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48,
        0xff, 0xc1, 0xeb, 0xb2, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44,
        0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0x9f, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00,
        0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e,
        0x41, 0x5d, 0x41, 0x5c, 0x5b,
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
        0xc9, 0x4c, 0x39, 0xc1, 0x0f, 0x83, 0x8f, 0x00, 0x00, 0x00, 0x41, 0x0f, 0xb6, 0x04, 0x0a,
        0x0a, 0x04, 0x0b, 0x75, 0x5b, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10,
        0x0c, 0xcb, 0xf2, 0x0f, 0x59, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0,
        0x3f, 0x48, 0xba, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73,
        0x48, 0x48, 0x85, 0xc0, 0x75, 0x1d, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x0f, 0xba, 0xf0, 0x3f,
        0x48, 0x85, 0xc0, 0x74, 0x0f, 0x66, 0x48, 0x0f, 0x7e, 0xc8, 0x48, 0x0f, 0xba, 0xf0, 0x3f,
        0x48, 0x85, 0xc0, 0x75, 0x26, 0xf2, 0x0f, 0x11, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x00, 0x48, 0xff, 0xc1, 0xeb, 0x92, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41,
        0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xe9, 0x7c, 0xff, 0xff, 0xff, 0x48, 0xc7,
        0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41,
        0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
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
        0xc9, 0x4c, 0x39, 0xc1, 0x0f, 0x83, 0x8f, 0x00, 0x00, 0x00, 0x41, 0x0f, 0xb6, 0x04, 0x0a,
        0x0a, 0x04, 0x0b, 0x75, 0x5b, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0xf2, 0x41, 0x0f, 0x10,
        0x0c, 0xcb, 0x66, 0x48, 0x0f, 0x7e, 0xc8, 0x48, 0x0f, 0xba, 0xf0, 0x3f, 0x48, 0x85, 0xc0,
        0x74, 0x56, 0xf2, 0x0f, 0x5e, 0xc1, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf0,
        0x3f, 0x48, 0xba, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f, 0x48, 0x39, 0xd0, 0x73,
        0x39, 0x48, 0x85, 0xc0, 0x75, 0x0e, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x0f, 0xba, 0xf0, 0x3f,
        0x48, 0x85, 0xc0, 0x75, 0x26, 0xf2, 0x0f, 0x11, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00,
        0x00, 0x48, 0xff, 0xc1, 0xeb, 0x92, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41,
        0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xe9, 0x7c, 0xff, 0xff, 0xff, 0x48, 0xc7,
        0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41,
        0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b,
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
const X64_I4CMP: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x0f, 0xaf, 0xc0, 0x4d, 0x8d, 0x1c, 0xc4, 0x48, 0x8b, 0x5f, 0x48, 0x48, 0x01, 0xc3, 0x31,
        0xc9, 0x4c, 0x39, 0xc1, 0x73, 0x61, 0x41, 0x0f, 0xb6, 0x04, 0x0a, 0x0a, 0x04, 0x0b, 0x75,
        0x30, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0, 0x48, 0x39, 0xd0, 0x75, 0x37, 0x4d, 0x8b,
        0x34, 0xcb, 0x49, 0x63, 0xd6, 0x49, 0x39, 0xd6, 0x75, 0x2b, 0x44, 0x39, 0xf0, 0x0f, 0x94,
        0xc0, 0x0f, 0xb6, 0xc0, 0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48,
        0xff, 0xc1, 0xeb, 0xc1, 0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44,
        0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xae, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00,
        0x00, 0x48, 0x89, 0x4f, 0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e,
        0x41, 0x5d, 0x41, 0x5c, 0x5b,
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
            offset: 119,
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
const X64_I4NEG: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0x31, 0xc9, 0x4c, 0x39, 0xc1, 0x73,
        0x4f, 0x41, 0x80, 0x3c, 0x0a, 0x00, 0x75, 0x21, 0x49, 0x8b, 0x04, 0xc9, 0x48, 0x63, 0xd0,
        0x48, 0x39, 0xd0, 0x75, 0x28, 0xf7, 0xd8, 0x70, 0x24, 0x48, 0x98, 0x48, 0x89, 0x04, 0xce,
        0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xd3, 0x48, 0xc7, 0x04, 0xce,
        0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48, 0xff, 0xc1, 0xeb, 0xc0,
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
    ],
};
const X64_FNEG: StencilMeta = StencilMeta {
    bytes: &[
        0x53, 0x41, 0x54, 0x41, 0x55, 0x41, 0x56, 0x4c, 0x8b, 0x07, 0x4c, 0x8b, 0x67, 0x40, 0xb8,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x49, 0x8d, 0x34, 0xc4, 0x4c, 0x8b, 0x6f,
        0x48, 0x49, 0x01, 0xc5, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x49, 0x0f, 0xaf, 0xc0, 0x4d, 0x8d,
        0x0c, 0xc4, 0x4c, 0x8b, 0x57, 0x48, 0x49, 0x01, 0xc2, 0x31, 0xc9, 0x4c, 0x39, 0xc1, 0x73,
        0x53, 0x41, 0x80, 0x3c, 0x0a, 0x00, 0x75, 0x25, 0xf2, 0x41, 0x0f, 0x10, 0x04, 0xc9, 0x66,
        0x0f, 0x2e, 0xc0, 0x7a, 0x2c, 0x66, 0x48, 0x0f, 0x7e, 0xc0, 0x48, 0x0f, 0xba, 0xf8, 0x3f,
        0x48, 0x89, 0x04, 0xce, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x00, 0x48, 0xff, 0xc1, 0xeb, 0xcf,
        0x48, 0xc7, 0x04, 0xce, 0x00, 0x00, 0x00, 0x00, 0x41, 0xc6, 0x44, 0x0d, 0x00, 0x01, 0x48,
        0xff, 0xc1, 0xeb, 0xbc, 0x48, 0xc7, 0x47, 0x08, 0x01, 0x00, 0x00, 0x00, 0x48, 0x89, 0x4f,
        0x10, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c, 0x5b, 0xc3, 0x41, 0x5e, 0x41, 0x5d, 0x41, 0x5c,
        0x5b,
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
    /// Checked 32-bit signed integer arithmetic (PostgreSQL `int4pl`/`mi`/`mul`/`div`).
    Int4Arith(ArithOp, u16, u16),
    RealArith(ArithOp, u16, u16),
    IntCmp(CmpOp, u16, u16),
    /// Checked 32-bit signed integer comparison (PostgreSQL `int4eq`..`int4ge`).
    Int4Cmp(CmpOp, u16, u16),
    RealCmp(CmpOp, u16, u16),
    Neg(u16),
    /// Checked 32-bit signed integer negation (PostgreSQL `int4um`).
    Int4Neg(u16),
    /// IEEE-754 binary64 negation (PostgreSQL `float8um`, SQLite NaN -> NULL).
    RealNeg(u16),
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
                Op::IntArith(_, a, b) | Op::Int4Arith(_, a, b) | Op::And(a, b) => {
                    typed(&types, a, ColumnType::Int)?;
                    typed(&types, b, ColumnType::Int)?;
                    ColumnType::Int
                }
                Op::RealArith(_, a, b) => {
                    typed(&types, a, ColumnType::Real)?;
                    typed(&types, b, ColumnType::Real)?;
                    ColumnType::Real
                }
                Op::IntCmp(_, a, b) | Op::Int4Cmp(_, a, b) => {
                    typed(&types, a, ColumnType::Int)?;
                    typed(&types, b, ColumnType::Int)?;
                    ColumnType::Int
                }
                Op::RealCmp(_, a, b) => {
                    typed(&types, a, ColumnType::Real)?;
                    typed(&types, b, ColumnType::Real)?;
                    ColumnType::Int
                }
                Op::Neg(a) | Op::Int4Neg(a) => {
                    typed(&types, a, ColumnType::Int)?;
                    ColumnType::Int
                }
                Op::RealNeg(a) => {
                    typed(&types, a, ColumnType::Real)?;
                    ColumnType::Real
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

    pub fn agg(&self) -> Option<AggWhere> {
        self.agg
    }

    pub fn slots(&self) -> usize {
        self.types.len()
    }

    pub(crate) fn ops_len(&self) -> usize {
        self.ops.len()
    }

    pub(crate) fn slot_type(&self, slot: usize) -> Option<ColumnType> {
        self.types.get(slot).copied()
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

    /// Resizes this batch to hold `rows` rows, reusing existing backing capacity when possible.
    pub fn prepare_rows(&mut self, rows: usize) -> Result<(), PlanError> {
        let cells = self
            .types
            .len()
            .checked_mul(rows)
            .ok_or(PlanError::SizeOverflow)?;
        self.values.clear();
        self.nulls.clear();
        self.values
            .try_reserve(cells)
            .map_err(|_| PlanError::SizeOverflow)?;
        self.nulls
            .try_reserve(cells)
            .map_err(|_| PlanError::SizeOverflow)?;
        self.values.resize(cells, 0);
        self.nulls.resize(cells, 0);
        self.rows = rows;
        Ok(())
    }

    /// Compacts a partially filled batch from `self.rows` down to `new_rows` (`new_rows <= self.rows`)
    /// so every input slot stays contiguous in slot-major order without reallocating.
    pub fn compact_rows(&mut self, new_rows: usize) -> Result<(), PlanError> {
        if new_rows > self.rows {
            return Err(PlanError::RowOutOfRange { row: new_rows });
        }
        if new_rows == self.rows {
            return Ok(());
        }
        let old_rows = self.rows;
        for slot in 1..self.inputs {
            let src = slot.checked_mul(old_rows).ok_or(PlanError::SizeOverflow)?;
            let src_end = src.checked_add(new_rows).ok_or(PlanError::SizeOverflow)?;
            let dst = slot.checked_mul(new_rows).ok_or(PlanError::SizeOverflow)?;
            if src_end > self.values.len() || src_end > self.nulls.len() {
                return Err(PlanError::SizeOverflow);
            }
            self.values.copy_within(src..src_end, dst);
            self.nulls.copy_within(src..src_end, dst);
        }
        let cells = self
            .types
            .len()
            .checked_mul(new_rows)
            .ok_or(PlanError::SizeOverflow)?;
        self.values.truncate(cells);
        self.nulls.truncate(cells);
        self.rows = new_rows;
        Ok(())
    }

    /// Resizes this batch to hold `rows` rows without zero-filling already-allocated elements,
    /// returning `true` if either backing vector grew its heap capacity. Callers must overwrite
    /// every input slot `0..self.inputs` for rows `0..rows` before executing a kernel (operations
    /// overwrite every non-input slot).
    pub(crate) fn prepare_rows_reuse_tracking(&mut self, rows: usize) -> Result<bool, PlanError> {
        let cells = self
            .types
            .len()
            .checked_mul(rows)
            .ok_or(PlanError::SizeOverflow)?;
        let prev_vcap = self.values.capacity();
        let prev_ncap = self.nulls.capacity();
        if self.values.len() < cells {
            self.values
                .try_reserve(cells.saturating_sub(self.values.len()))
                .map_err(|_| PlanError::SizeOverflow)?;
            self.values.resize(cells, 0);
        } else {
            self.values.truncate(cells);
        }
        if self.nulls.len() < cells {
            self.nulls
                .try_reserve(cells.saturating_sub(self.nulls.len()))
                .map_err(|_| PlanError::SizeOverflow)?;
            self.nulls.resize(cells, 0);
        } else {
            self.nulls.truncate(cells);
        }
        self.rows = rows;
        Ok(self.values.capacity() > prev_vcap || self.nulls.capacity() > prev_ncap)
    }

    /// Mutably borrows the flat slot-major `(values, nulls, stride)` buffers for direct columnar
    /// packing (`slot * stride + row`).
    pub(crate) fn raw_buffers_mut(&mut self) -> (&mut [u64], &mut [u8], usize) {
        (&mut self.values, &mut self.nulls, self.rows)
    }

    /// Borrow a slot's contiguous `(values, nulls)` slices for all `self.rows` rows.
    pub(crate) fn slot_slices(&self, slot: usize) -> Option<(&[u64], &[u8])> {
        if slot >= self.types.len() {
            return None;
        }
        let start = slot.checked_mul(self.rows)?;
        let end = start.checked_add(self.rows)?;
        Some((self.values.get(start..end)?, self.nulls.get(start..end)?))
    }

    /// Mutably borrow a slot's contiguous `(values, nulls)` slices for all `self.rows` rows.
    pub(crate) fn slot_slices_mut(&mut self, slot: usize) -> Option<(&mut [u64], &mut [u8])> {
        if slot >= self.types.len() {
            return None;
        }
        let start = slot.checked_mul(self.rows)?;
        let end = start.checked_add(self.rows)?;
        Some((
            self.values.get_mut(start..end)?,
            self.nulls.get_mut(start..end)?,
        ))
    }

    /// Reads the cell at `(slot, row)`.
    pub fn read_cell(&self, slot: usize, row: usize) -> Cell {
        self.cell(slot, row)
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
    /// PostgreSQL 22003 `numeric_value_out_of_range` (`bigint` or `float8`).
    NumericValueOutOfRange,
    /// PostgreSQL 22003 `numeric_value_out_of_range` (`integer` / `int4`).
    Int4OutOfRange,
    /// PostgreSQL 22012 `division_by_zero`.
    DivisionByZero,
    /// Stored integer outside PostgreSQL `int4` (`i32::MIN..=i32::MAX`), matching `from_engine`.
    InvalidInt4,
    Plan(PlanError),
}

impl KernelError {
    pub fn sqlstate(self) -> Option<&'static str> {
        match self {
            KernelError::NumericValueOutOfRange | KernelError::Int4OutOfRange => Some("22003"),
            KernelError::DivisionByZero => Some("22012"),
            KernelError::IntegerOverflow | KernelError::InvalidInt4 | KernelError::Plan(_) => None,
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

    pub(crate) fn set_carried_int_sum(&mut self, sum: i64) {
        self.int_sum = i128::from(sum);
        self.real = None;
        self.count_star = 0;
        self.count = 0;
        self.min = Cell::Null;
        self.max = Cell::Null;
    }

    pub(crate) fn int_sum(&self) -> i128 {
        self.int_sum
    }

    pub(crate) fn count_star(&self) -> u64 {
        self.count_star
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn min_cell(&self) -> Cell {
        self.min
    }

    pub(crate) fn max_cell(&self) -> Cell {
        self.max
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

pub(crate) fn truthy(cell: Cell) -> bool {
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

/// Converts `i` to IEEE-754 binary64 iff `i` is representable with zero rounding error.
///
/// A non-zero magnitude `m = |i|` is exact in binary64 iff stripping its trailing zero bits leaves
/// a significand `< 2^53` (`f64::MANTISSA_DIGITS`); `0..=63` trailing zeros always fit in binary64's
/// normal exponent range. Accepts `±2^53`, `i64::MIN` (`-2^63`), and exact multiples of powers of
/// two while rejecting `±(2^53 + 1)`, `i64::MAX`, and every other rounded integer.
#[inline]
pub(crate) fn exact_i64_to_f64(i: i64) -> Option<f64> {
    const SIGNIFICAND_LIMIT: u64 = 1u64 << f64::MANTISSA_DIGITS;
    let mag = i.unsigned_abs();
    if mag == 0 {
        return Some(0.0);
    }
    let sig = mag.checked_shr(mag.trailing_zeros())?;
    if sig < SIGNIFICAND_LIMIT {
        Some(i as f64)
    } else {
        None
    }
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

fn int4_arith(dialect: Dialect, op: ArithOp, a: Cell, b: Cell) -> Result<Cell, KernelError> {
    match (a, b) {
        (Cell::Null, _) | (_, Cell::Null) => Ok(Cell::Null),
        (Cell::Int(a), Cell::Int(b)) => {
            let a32 = i32::try_from(a).map_err(|_| KernelError::InvalidInt4)?;
            let b32 = i32::try_from(b).map_err(|_| KernelError::InvalidInt4)?;
            if op == ArithOp::Div && b32 == 0 {
                return match dialect {
                    Dialect::Sqlite => Ok(Cell::Null),
                    Dialect::Postgres => Err(KernelError::DivisionByZero),
                };
            }
            let exact = match op {
                ArithOp::Add => a32.checked_add(b32),
                ArithOp::Sub => a32.checked_sub(b32),
                ArithOp::Mul => a32.checked_mul(b32),
                ArithOp::Div => a32.checked_div(b32),
            };
            match exact {
                Some(v) => Ok(Cell::Int(i64::from(v))),
                None => Err(KernelError::Int4OutOfRange),
            }
        }
        _ => Err(KernelError::InvalidInt4),
    }
}

fn int4_compare(op: CmpOp, a: Cell, b: Cell) -> Result<Cell, KernelError> {
    match (a, b) {
        (Cell::Null, _) | (_, Cell::Null) => Ok(Cell::Null),
        (Cell::Int(a), Cell::Int(b)) => {
            let a32 = i32::try_from(a).map_err(|_| KernelError::InvalidInt4)?;
            let b32 = i32::try_from(b).map_err(|_| KernelError::InvalidInt4)?;
            Ok(Cell::Int(i64::from(holds(op, a32.cmp(&b32)))))
        }
        _ => Err(KernelError::InvalidInt4),
    }
}

fn int4_negate(a: Cell) -> Result<Cell, KernelError> {
    match a {
        Cell::Null => Ok(Cell::Null),
        Cell::Int(v) => {
            let v32 = i32::try_from(v).map_err(|_| KernelError::InvalidInt4)?;
            match v32.checked_neg() {
                Some(n) => Ok(Cell::Int(i64::from(n))),
                None => Err(KernelError::Int4OutOfRange),
            }
        }
        _ => Err(KernelError::InvalidInt4),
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

/// Outcome of running a [`KernelPlan`] in-place into [`Batch`] slots without allocating an
/// output `Vec<Cell>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InPlaceOutcome {
    /// All output slots in `batch` and `agg` were computed cleanly.
    Ran,
    /// An edge case (overflow, NaN, division by zero, or non-integral carried sum) requires the
    /// exact scalar `eval_tier0_row` interpreter; `agg` was left untouched.
    NeedScalar,
}

#[derive(Debug, Clone, Copy)]
struct SimdAggI64 {
    sum: i64,
    abs_sum: u64,
    count_star: u64,
    count: u64,
    min: i64,
    max: i64,
}

#[inline]
fn cmp_i64(op: CmpOp, a: i64, b: i64) -> bool {
    match op {
        CmpOp::Eq => a == b,
        CmpOp::Ne => a != b,
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
        CmpOp::Gt => a > b,
        CmpOp::Ge => a >= b,
    }
}

#[inline]
fn cmp_f64_ordered(op: CmpOp, a: f64, b: f64) -> bool {
    match op {
        CmpOp::Eq => a == b,
        CmpOp::Ne => a != b,
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
        CmpOp::Gt => a > b,
        CmpOp::Ge => a >= b,
    }
}

fn simd_int_arith(
    op: ArithOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    let scalar_lane = |a_bits: u64, a_null: u8, b_bits: u64, b_null: u8| -> Option<(u64, u8)> {
        if (a_null | b_null) != 0 {
            return Some((0, 1));
        }
        let a = a_bits.cast_signed();
        let b = b_bits.cast_signed();
        let r = match op {
            ArithOp::Add => a.checked_add(b)?,
            ArithOp::Sub => a.checked_sub(b)?,
            ArithOp::Mul => a.checked_mul(b)?,
            ArithOp::Div => {
                if b == 0 {
                    return None;
                }
                a.checked_div(b)?
            }
        };
        Some((r.cast_unsigned(), 0))
    };

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        if (u32::from_ne_bytes([na0, na1, na2, na3]) | u32::from_ne_bytes([nb0, nb1, nb2, nb3]))
            == 0
        {
            let sa0 = a0.cast_signed();
            let sa1 = a1.cast_signed();
            let sa2 = a2.cast_signed();
            let sa3 = a3.cast_signed();
            let sb0 = b0.cast_signed();
            let sb1 = b1.cast_signed();
            let sb2 = b2.cast_signed();
            let sb3 = b3.cast_signed();
            match op {
                ArithOp::Add => {
                    let r0 = sa0.wrapping_add(sb0);
                    let r1 = sa1.wrapping_add(sb1);
                    let r2 = sa2.wrapping_add(sb2);
                    let r3 = sa3.wrapping_add(sb3);
                    let ov = ((r0 ^ sa0) & (r0 ^ sb0))
                        | ((r1 ^ sa1) & (r1 ^ sb1))
                        | ((r2 ^ sa2) & (r2 ^ sb2))
                        | ((r3 ^ sa3) & (r3 ^ sb3));
                    if ov < 0 {
                        return false;
                    }
                    *dst_v = [
                        r0.cast_unsigned(),
                        r1.cast_unsigned(),
                        r2.cast_unsigned(),
                        r3.cast_unsigned(),
                    ];
                    *dst_n = [0, 0, 0, 0];
                    continue;
                }
                ArithOp::Sub => {
                    let r0 = sa0.wrapping_sub(sb0);
                    let r1 = sa1.wrapping_sub(sb1);
                    let r2 = sa2.wrapping_sub(sb2);
                    let r3 = sa3.wrapping_sub(sb3);
                    let ov = ((sa0 ^ sb0) & (sa0 ^ r0))
                        | ((sa1 ^ sb1) & (sa1 ^ r1))
                        | ((sa2 ^ sb2) & (sa2 ^ r2))
                        | ((sa3 ^ sb3) & (sa3 ^ r3));
                    if ov < 0 {
                        return false;
                    }
                    *dst_v = [
                        r0.cast_unsigned(),
                        r1.cast_unsigned(),
                        r2.cast_unsigned(),
                        r3.cast_unsigned(),
                    ];
                    *dst_n = [0, 0, 0, 0];
                    continue;
                }
                ArithOp::Mul | ArithOp::Div => {}
            }
        }
        let Some((v0, n0)) = scalar_lane(a0, na0, b0, nb0) else {
            return false;
        };
        let Some((v1, n1)) = scalar_lane(a1, na1, b1, nb1) else {
            return false;
        };
        let Some((v2, n2)) = scalar_lane(a2, na2, b2, nb2) else {
            return false;
        };
        let Some((v3, n3)) = scalar_lane(a3, na3, b3, nb3) else {
            return false;
        };
        *dst_v = [v0, v1, v2, v3];
        *dst_n = [n0, n1, n2, n3];
    }

    for ((((&a_bits, &a_null), (&b_bits, &b_null)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        let Some((v, n)) = scalar_lane(a_bits, a_null, b_bits, b_null) else {
            return false;
        };
        *dst_v = v;
        *dst_n = n;
    }
    true
}

fn simd_real_arith(
    op: ArithOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    let finite_lane = |a: f64, b: f64| -> Option<f64> {
        if !a.is_finite() || !b.is_finite() {
            return None;
        }
        let r = match op {
            ArithOp::Add => a + b,
            ArithOp::Sub => a - b,
            ArithOp::Mul => a * b,
            ArithOp::Div => {
                if b == 0.0 {
                    return None;
                }
                a / b
            }
        };
        if !r.is_finite() {
            return None;
        }
        let underflow = r == 0.0
            && a != 0.0
            && match op {
                ArithOp::Mul => b != 0.0,
                ArithOp::Div => true,
                ArithOp::Add | ArithOp::Sub => false,
            };
        if underflow {
            return None;
        }
        Some(r)
    };

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        if (u32::from_ne_bytes([na0, na1, na2, na3]) | u32::from_ne_bytes([nb0, nb1, nb2, nb3]))
            == 0
        {
            let fa0 = f64::from_bits(a0);
            let fa1 = f64::from_bits(a1);
            let fa2 = f64::from_bits(a2);
            let fa3 = f64::from_bits(a3);
            let fb0 = f64::from_bits(b0);
            let fb1 = f64::from_bits(b1);
            let fb2 = f64::from_bits(b2);
            let fb3 = f64::from_bits(b3);
            let (Some(r0), Some(r1), Some(r2), Some(r3)) = (
                finite_lane(fa0, fb0),
                finite_lane(fa1, fb1),
                finite_lane(fa2, fb2),
                finite_lane(fa3, fb3),
            ) else {
                return false;
            };
            *dst_v = [r0.to_bits(), r1.to_bits(), r2.to_bits(), r3.to_bits()];
            *dst_n = [0, 0, 0, 0];
            continue;
        }
        let lane = |ab: u64, an_b: u8, bb: u64, bn_b: u8| -> Option<(u64, u8)> {
            if (an_b | bn_b) != 0 {
                return Some((0, 1));
            }
            let r = finite_lane(f64::from_bits(ab), f64::from_bits(bb))?;
            Some((r.to_bits(), 0))
        };
        let (Some((v0, n0)), Some((v1, n1)), Some((v2, n2)), Some((v3, n3))) = (
            lane(a0, na0, b0, nb0),
            lane(a1, na1, b1, nb1),
            lane(a2, na2, b2, nb2),
            lane(a3, na3, b3, nb3),
        ) else {
            return false;
        };
        *dst_v = [v0, v1, v2, v3];
        *dst_n = [n0, n1, n2, n3];
    }

    for ((((&ab, &an_b), (&bb, &bn_b)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if (an_b | bn_b) != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let Some(r) = finite_lane(f64::from_bits(ab), f64::from_bits(bb)) else {
                return false;
            };
            *dst_v = r.to_bits();
            *dst_n = 0;
        }
    }
    true
}

fn simd_int_cmp(
    op: CmpOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let c0 = u64::from(cmp_i64(op, a0.cast_signed(), b0.cast_signed()));
        let c1 = u64::from(cmp_i64(op, a1.cast_signed(), b1.cast_signed()));
        let c2 = u64::from(cmp_i64(op, a2.cast_signed(), b2.cast_signed()));
        let c3 = u64::from(cmp_i64(op, a3.cast_signed(), b3.cast_signed()));
        let m0 = u8::from((na0 | nb0) != 0);
        let m1 = u8::from((na1 | nb1) != 0);
        let m2 = u8::from((na2 | nb2) != 0);
        let m3 = u8::from((na3 | nb3) != 0);
        *dst_v = [
            if m0 == 0 { c0 } else { 0 },
            if m1 == 0 { c1 } else { 0 },
            if m2 == 0 { c2 } else { 0 },
            if m3 == 0 { c3 } else { 0 },
        ];
        *dst_n = [m0, m1, m2, m3];
    }

    for ((((&ab, &an_b), (&bb, &bn_b)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if (an_b | bn_b) != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            *dst_v = u64::from(cmp_i64(op, ab.cast_signed(), bb.cast_signed()));
            *dst_n = 0;
        }
    }
}

fn simd_real_cmp(
    op: CmpOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let m0 = u8::from((na0 | nb0) != 0);
        let m1 = u8::from((na1 | nb1) != 0);
        let m2 = u8::from((na2 | nb2) != 0);
        let m3 = u8::from((na3 | nb3) != 0);
        let fa0 = f64::from_bits(a0);
        let fa1 = f64::from_bits(a1);
        let fa2 = f64::from_bits(a2);
        let fa3 = f64::from_bits(a3);
        let fb0 = f64::from_bits(b0);
        let fb1 = f64::from_bits(b1);
        let fb2 = f64::from_bits(b2);
        let fb3 = f64::from_bits(b3);
        let any_nan = (m0 == 0 && (fa0.is_nan() || fb0.is_nan()))
            || (m1 == 0 && (fa1.is_nan() || fb1.is_nan()))
            || (m2 == 0 && (fa2.is_nan() || fb2.is_nan()))
            || (m3 == 0 && (fa3.is_nan() || fb3.is_nan()));
        if any_nan {
            return false;
        }
        *dst_v = [
            if m0 == 0 {
                u64::from(cmp_f64_ordered(op, fa0, fb0))
            } else {
                0
            },
            if m1 == 0 {
                u64::from(cmp_f64_ordered(op, fa1, fb1))
            } else {
                0
            },
            if m2 == 0 {
                u64::from(cmp_f64_ordered(op, fa2, fb2))
            } else {
                0
            },
            if m3 == 0 {
                u64::from(cmp_f64_ordered(op, fa3, fb3))
            } else {
                0
            },
        ];
        *dst_n = [m0, m1, m2, m3];
    }

    for ((((&ab, &an_b), (&bb, &bn_b)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if (an_b | bn_b) != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let fa = f64::from_bits(ab);
            let fb = f64::from_bits(bb);
            if fa.is_nan() || fb.is_nan() {
                return false;
            }
            *dst_v = u64::from(cmp_f64_ordered(op, fa, fb));
            *dst_n = 0;
        }
    }
    true
}

fn simd_int_neg(av: &[u64], an: &[u8], dv: &mut [u64], dn: &mut [u8]) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (((&[a0, a1, a2, a3], &[n0, n1, n2, n3]), dst_v), dst_n) in avc
        .iter()
        .zip(anc.iter())
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let s0 = a0.cast_signed();
        let s1 = a1.cast_signed();
        let s2 = a2.cast_signed();
        let s3 = a3.cast_signed();
        if (n0 == 0 && s0 == i64::MIN)
            || (n1 == 0 && s1 == i64::MIN)
            || (n2 == 0 && s2 == i64::MIN)
            || (n3 == 0 && s3 == i64::MIN)
        {
            return false;
        }
        *dst_v = [
            if n0 == 0 {
                0i64.wrapping_sub(s0).cast_unsigned()
            } else {
                0
            },
            if n1 == 0 {
                0i64.wrapping_sub(s1).cast_unsigned()
            } else {
                0
            },
            if n2 == 0 {
                0i64.wrapping_sub(s2).cast_unsigned()
            } else {
                0
            },
            if n3 == 0 {
                0i64.wrapping_sub(s3).cast_unsigned()
            } else {
                0
            },
        ];
        *dst_n = [
            u8::from(n0 != 0),
            u8::from(n1 != 0),
            u8::from(n2 != 0),
            u8::from(n3 != 0),
        ];
    }

    for (((&ab, &nb), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if nb != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let Some(neg) = ab.cast_signed().checked_neg() else {
                return false;
            };
            *dst_v = neg.cast_unsigned();
            *dst_n = 0;
        }
    }
    true
}

#[inline]
fn is_i32_bits(v: i64) -> bool {
    v.wrapping_shl(32).wrapping_shr(32) == v
}

fn simd_int4_arith(
    op: ArithOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    let scalar_lane = |a_bits: u64, a_null: u8, b_bits: u64, b_null: u8| -> Option<(u64, u8)> {
        if (a_null | b_null) != 0 {
            return Some((0, 1));
        }
        let a = i32::try_from(a_bits.cast_signed()).ok()?;
        let b = i32::try_from(b_bits.cast_signed()).ok()?;
        let r = match op {
            ArithOp::Add => a.checked_add(b)?,
            ArithOp::Sub => a.checked_sub(b)?,
            ArithOp::Mul => a.checked_mul(b)?,
            ArithOp::Div => {
                if b == 0 {
                    return None;
                }
                a.checked_div(b)?
            }
        };
        Some((i64::from(r).cast_unsigned(), 0))
    };

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        if (u32::from_ne_bytes([na0, na1, na2, na3]) | u32::from_ne_bytes([nb0, nb1, nb2, nb3]))
            == 0
        {
            let sa0 = a0.cast_signed();
            let sa1 = a1.cast_signed();
            let sa2 = a2.cast_signed();
            let sa3 = a3.cast_signed();
            let sb0 = b0.cast_signed();
            let sb1 = b1.cast_signed();
            let sb2 = b2.cast_signed();
            let sb3 = b3.cast_signed();
            if !(is_i32_bits(sa0)
                && is_i32_bits(sa1)
                && is_i32_bits(sa2)
                && is_i32_bits(sa3)
                && is_i32_bits(sb0)
                && is_i32_bits(sb1)
                && is_i32_bits(sb2)
                && is_i32_bits(sb3))
            {
                return false;
            }
            match op {
                ArithOp::Add => {
                    let r0 = sa0.wrapping_add(sb0);
                    let r1 = sa1.wrapping_add(sb1);
                    let r2 = sa2.wrapping_add(sb2);
                    let r3 = sa3.wrapping_add(sb3);
                    if !(is_i32_bits(r0) && is_i32_bits(r1) && is_i32_bits(r2) && is_i32_bits(r3)) {
                        return false;
                    }
                    *dst_v = [
                        r0.cast_unsigned(),
                        r1.cast_unsigned(),
                        r2.cast_unsigned(),
                        r3.cast_unsigned(),
                    ];
                    *dst_n = [0, 0, 0, 0];
                    continue;
                }
                ArithOp::Sub => {
                    let r0 = sa0.wrapping_sub(sb0);
                    let r1 = sa1.wrapping_sub(sb1);
                    let r2 = sa2.wrapping_sub(sb2);
                    let r3 = sa3.wrapping_sub(sb3);
                    if !(is_i32_bits(r0) && is_i32_bits(r1) && is_i32_bits(r2) && is_i32_bits(r3)) {
                        return false;
                    }
                    *dst_v = [
                        r0.cast_unsigned(),
                        r1.cast_unsigned(),
                        r2.cast_unsigned(),
                        r3.cast_unsigned(),
                    ];
                    *dst_n = [0, 0, 0, 0];
                    continue;
                }
                ArithOp::Mul => {
                    let r0 = sa0.wrapping_mul(sb0);
                    let r1 = sa1.wrapping_mul(sb1);
                    let r2 = sa2.wrapping_mul(sb2);
                    let r3 = sa3.wrapping_mul(sb3);
                    if !(is_i32_bits(r0) && is_i32_bits(r1) && is_i32_bits(r2) && is_i32_bits(r3)) {
                        return false;
                    }
                    *dst_v = [
                        r0.cast_unsigned(),
                        r1.cast_unsigned(),
                        r2.cast_unsigned(),
                        r3.cast_unsigned(),
                    ];
                    *dst_n = [0, 0, 0, 0];
                    continue;
                }
                ArithOp::Div => {}
            }
        }
        let Some((v0, n0)) = scalar_lane(a0, na0, b0, nb0) else {
            return false;
        };
        let Some((v1, n1)) = scalar_lane(a1, na1, b1, nb1) else {
            return false;
        };
        let Some((v2, n2)) = scalar_lane(a2, na2, b2, nb2) else {
            return false;
        };
        let Some((v3, n3)) = scalar_lane(a3, na3, b3, nb3) else {
            return false;
        };
        *dst_v = [v0, v1, v2, v3];
        *dst_n = [n0, n1, n2, n3];
    }

    for ((((&a_bits, &a_null), (&b_bits, &b_null)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        let Some((v, n)) = scalar_lane(a_bits, a_null, b_bits, b_null) else {
            return false;
        };
        *dst_v = v;
        *dst_n = n;
    }
    true
}

fn simd_int4_cmp(
    op: CmpOp,
    av: &[u64],
    an: &[u8],
    bv: &[u64],
    bn: &[u8],
    dv: &mut [u64],
    dn: &mut [u8],
) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let m0 = u8::from((na0 | nb0) != 0);
        let m1 = u8::from((na1 | nb1) != 0);
        let m2 = u8::from((na2 | nb2) != 0);
        let m3 = u8::from((na3 | nb3) != 0);
        let sa0 = a0.cast_signed();
        let sa1 = a1.cast_signed();
        let sa2 = a2.cast_signed();
        let sa3 = a3.cast_signed();
        let sb0 = b0.cast_signed();
        let sb1 = b1.cast_signed();
        let sb2 = b2.cast_signed();
        let sb3 = b3.cast_signed();
        if (m0 == 0 && (!is_i32_bits(sa0) || !is_i32_bits(sb0)))
            || (m1 == 0 && (!is_i32_bits(sa1) || !is_i32_bits(sb1)))
            || (m2 == 0 && (!is_i32_bits(sa2) || !is_i32_bits(sb2)))
            || (m3 == 0 && (!is_i32_bits(sa3) || !is_i32_bits(sb3)))
        {
            return false;
        }
        *dst_v = [
            if m0 == 0 {
                u64::from(cmp_i64(op, sa0, sb0))
            } else {
                0
            },
            if m1 == 0 {
                u64::from(cmp_i64(op, sa1, sb1))
            } else {
                0
            },
            if m2 == 0 {
                u64::from(cmp_i64(op, sa2, sb2))
            } else {
                0
            },
            if m3 == 0 {
                u64::from(cmp_i64(op, sa3, sb3))
            } else {
                0
            },
        ];
        *dst_n = [m0, m1, m2, m3];
    }

    for ((((&ab, &an_b), (&bb, &bn_b)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if (an_b | bn_b) != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let sa = ab.cast_signed();
            let sb = bb.cast_signed();
            if !is_i32_bits(sa) || !is_i32_bits(sb) {
                return false;
            }
            *dst_v = u64::from(cmp_i64(op, sa, sb));
            *dst_n = 0;
        }
    }
    true
}

fn simd_int4_neg(av: &[u64], an: &[u8], dv: &mut [u64], dn: &mut [u8]) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (((&[a0, a1, a2, a3], &[n0, n1, n2, n3]), dst_v), dst_n) in avc
        .iter()
        .zip(anc.iter())
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let s0 = a0.cast_signed();
        let s1 = a1.cast_signed();
        let s2 = a2.cast_signed();
        let s3 = a3.cast_signed();
        let min_i32 = i64::from(i32::MIN);
        if (n0 == 0 && (!is_i32_bits(s0) || s0 == min_i32))
            || (n1 == 0 && (!is_i32_bits(s1) || s1 == min_i32))
            || (n2 == 0 && (!is_i32_bits(s2) || s2 == min_i32))
            || (n3 == 0 && (!is_i32_bits(s3) || s3 == min_i32))
        {
            return false;
        }
        *dst_v = [
            if n0 == 0 {
                0i64.wrapping_sub(s0).cast_unsigned()
            } else {
                0
            },
            if n1 == 0 {
                0i64.wrapping_sub(s1).cast_unsigned()
            } else {
                0
            },
            if n2 == 0 {
                0i64.wrapping_sub(s2).cast_unsigned()
            } else {
                0
            },
            if n3 == 0 {
                0i64.wrapping_sub(s3).cast_unsigned()
            } else {
                0
            },
        ];
        *dst_n = [
            u8::from(n0 != 0),
            u8::from(n1 != 0),
            u8::from(n2 != 0),
            u8::from(n3 != 0),
        ];
    }

    for (((&ab, &nb), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if nb != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let Ok(v32) = i32::try_from(ab.cast_signed()) else {
                return false;
            };
            let Some(neg) = v32.checked_neg() else {
                return false;
            };
            *dst_v = i64::from(neg).cast_unsigned();
            *dst_n = 0;
        }
    }
    true
}

fn simd_real_neg(av: &[u64], an: &[u8], dv: &mut [u64], dn: &mut [u8]) -> bool {
    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (((&[a0, a1, a2, a3], &[n0, n1, n2, n3]), dst_v), dst_n) in avc
        .iter()
        .zip(anc.iter())
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let f0 = f64::from_bits(a0);
        let f1 = f64::from_bits(a1);
        let f2 = f64::from_bits(a2);
        let f3 = f64::from_bits(a3);
        if (n0 == 0 && f0.is_nan())
            || (n1 == 0 && f1.is_nan())
            || (n2 == 0 && f2.is_nan())
            || (n3 == 0 && f3.is_nan())
        {
            return false;
        }
        *dst_v = [
            if n0 == 0 { (-f0).to_bits() } else { 0 },
            if n1 == 0 { (-f1).to_bits() } else { 0 },
            if n2 == 0 { (-f2).to_bits() } else { 0 },
            if n3 == 0 { (-f3).to_bits() } else { 0 },
        ];
        *dst_n = [
            u8::from(n0 != 0),
            u8::from(n1 != 0),
            u8::from(n2 != 0),
            u8::from(n3 != 0),
        ];
    }

    for (((&ab, &nb), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        if nb != 0 {
            *dst_v = 0;
            *dst_n = 1;
        } else {
            let f = f64::from_bits(ab);
            if f.is_nan() {
                return false;
            }
            *dst_v = (-f).to_bits();
            *dst_n = 0;
        }
    }
    true
}

fn simd_and3(av: &[u64], an: &[u8], bv: &[u64], bn: &[u8], dv: &mut [u64], dn: &mut [u8]) {
    let lane = |ab: u64, an_b: u8, bb: u64, bn_b: u8| -> (u64, u8) {
        let a_false = an_b == 0 && ab == 0;
        let b_false = bn_b == 0 && bb == 0;
        if a_false || b_false {
            (0, 0)
        } else if (an_b | bn_b) != 0 {
            (0, 1)
        } else {
            (1, 0)
        }
    };

    let (avc, avr) = av.as_chunks::<4>();
    let (anc, anr) = an.as_chunks::<4>();
    let (bvc, bvr) = bv.as_chunks::<4>();
    let (bnc, bnr) = bn.as_chunks::<4>();
    let (dvc, dvr) = dv.as_chunks_mut::<4>();
    let (dnc, dnr) = dn.as_chunks_mut::<4>();

    for (
        (
            (
                (&[a0, a1, a2, a3], &[na0, na1, na2, na3]),
                (&[b0, b1, b2, b3], &[nb0, nb1, nb2, nb3]),
            ),
            dst_v,
        ),
        dst_n,
    ) in avc
        .iter()
        .zip(anc.iter())
        .zip(bvc.iter().zip(bnc.iter()))
        .zip(dvc.iter_mut())
        .zip(dnc.iter_mut())
    {
        let (v0, n0) = lane(a0, na0, b0, nb0);
        let (v1, n1) = lane(a1, na1, b1, nb1);
        let (v2, n2) = lane(a2, na2, b2, nb2);
        let (v3, n3) = lane(a3, na3, b3, nb3);
        *dst_v = [v0, v1, v2, v3];
        *dst_n = [n0, n1, n2, n3];
    }

    for ((((&ab, &an_b), (&bb, &bn_b)), dst_v), dst_n) in avr
        .iter()
        .zip(anr.iter())
        .zip(bvr.iter().zip(bnr.iter()))
        .zip(dvr.iter_mut())
        .zip(dnr.iter_mut())
    {
        let (v, n) = lane(ab, an_b, bb, bn_b);
        *dst_v = v;
        *dst_n = n;
    }
}

fn simd_agg_where_i64(pv: &[u64], pn: &[u8], vv: &[u64], vn: &[u8]) -> SimdAggI64 {
    let mut sum0 = 0i64;
    let mut sum1 = 0i64;
    let mut sum2 = 0i64;
    let mut sum3 = 0i64;
    let mut abs0 = 0u64;
    let mut abs1 = 0u64;
    let mut abs2 = 0u64;
    let mut abs3 = 0u64;
    let mut cstar0 = 0u64;
    let mut cstar1 = 0u64;
    let mut cstar2 = 0u64;
    let mut cstar3 = 0u64;
    let mut cnt0 = 0u64;
    let mut cnt1 = 0u64;
    let mut cnt2 = 0u64;
    let mut cnt3 = 0u64;
    let mut min0 = i64::MAX;
    let mut min1 = i64::MAX;
    let mut min2 = i64::MAX;
    let mut min3 = i64::MAX;
    let mut max0 = i64::MIN;
    let mut max1 = i64::MIN;
    let mut max2 = i64::MIN;
    let mut max3 = i64::MIN;

    let (pvc, pvr) = pv.as_chunks::<4>();
    let (pnc, pnr) = pn.as_chunks::<4>();
    let (vvc, vvr) = vv.as_chunks::<4>();
    let (vnc, vnr) = vn.as_chunks::<4>();

    for ((&[p0, p1, p2, p3], &[np0, np1, np2, np3]), (&[v0, v1, v2, v3], &[nv0, nv1, nv2, nv3])) in
        pvc.iter().zip(pnc.iter()).zip(vvc.iter().zip(vnc.iter()))
    {
        let pass0 = np0 == 0 && p0 != 0;
        let pass1 = np1 == 0 && p1 != 0;
        let pass2 = np2 == 0 && p2 != 0;
        let pass3 = np3 == 0 && p3 != 0;
        cstar0 = cstar0.wrapping_add(u64::from(pass0));
        cstar1 = cstar1.wrapping_add(u64::from(pass1));
        cstar2 = cstar2.wrapping_add(u64::from(pass2));
        cstar3 = cstar3.wrapping_add(u64::from(pass3));

        let ok0 = pass0 && nv0 == 0;
        let ok1 = pass1 && nv1 == 0;
        let ok2 = pass2 && nv2 == 0;
        let ok3 = pass3 && nv3 == 0;
        cnt0 = cnt0.wrapping_add(u64::from(ok0));
        cnt1 = cnt1.wrapping_add(u64::from(ok1));
        cnt2 = cnt2.wrapping_add(u64::from(ok2));
        cnt3 = cnt3.wrapping_add(u64::from(ok3));

        let s0 = v0.cast_signed();
        let s1 = v1.cast_signed();
        let s2 = v2.cast_signed();
        let s3 = v3.cast_signed();
        let m0 = if ok0 { s0 } else { 0 };
        let m1 = if ok1 { s1 } else { 0 };
        let m2 = if ok2 { s2 } else { 0 };
        let m3 = if ok3 { s3 } else { 0 };
        sum0 = sum0.wrapping_add(m0);
        sum1 = sum1.wrapping_add(m1);
        sum2 = sum2.wrapping_add(m2);
        sum3 = sum3.wrapping_add(m3);
        abs0 = abs0.saturating_add(m0.unsigned_abs());
        abs1 = abs1.saturating_add(m1.unsigned_abs());
        abs2 = abs2.saturating_add(m2.unsigned_abs());
        abs3 = abs3.saturating_add(m3.unsigned_abs());

        if ok0 {
            min0 = min0.min(s0);
            max0 = max0.max(s0);
        }
        if ok1 {
            min1 = min1.min(s1);
            max1 = max1.max(s1);
        }
        if ok2 {
            min2 = min2.min(s2);
            max2 = max2.max(s2);
        }
        if ok3 {
            min3 = min3.min(s3);
            max3 = max3.max(s3);
        }
    }

    for ((&pb, &npb), (&vb, &nvb)) in pvr.iter().zip(pnr.iter()).zip(vvr.iter().zip(vnr.iter())) {
        let pass = npb == 0 && pb != 0;
        cstar0 = cstar0.wrapping_add(u64::from(pass));
        if pass && nvb == 0 {
            let s = vb.cast_signed();
            cnt0 = cnt0.wrapping_add(1);
            sum0 = sum0.wrapping_add(s);
            abs0 = abs0.saturating_add(s.unsigned_abs());
            min0 = min0.min(s);
            max0 = max0.max(s);
        }
    }

    SimdAggI64 {
        sum: sum0
            .wrapping_add(sum1)
            .wrapping_add(sum2)
            .wrapping_add(sum3),
        abs_sum: abs0
            .saturating_add(abs1)
            .saturating_add(abs2)
            .saturating_add(abs3),
        count_star: cstar0
            .wrapping_add(cstar1)
            .wrapping_add(cstar2)
            .wrapping_add(cstar3),
        count: cnt0
            .wrapping_add(cnt1)
            .wrapping_add(cnt2)
            .wrapping_add(cnt3),
        min: min0.min(min1).min(min2).min(min3),
        max: max0.max(max1).max(max2).max(max3),
    }
}

/// Portable 4-wide auto-vectorizable SIMD Tier 0 kernel: evaluates `plan` in place into `batch`'s
/// output slots with zero heap allocations and zero `unsafe`. Returns `Ok(true)` when the whole
/// batch succeeded cleanly, or `Ok(false)` (leaving `agg` and input slots untouched) when any lane
/// hits an edge case (overflow, NaN, div-by-zero, underflow, non-integral carried sum) that must
/// run through exact row-by-row `eval_tier0_row`.
pub(crate) fn try_run_tier0_simd(
    plan: &KernelPlan,
    batch: &mut Batch,
    dialect: Dialect,
    agg: &mut AggState,
) -> Result<bool, KernelError> {
    if !batch.fits(plan) {
        return Err(PlanError::BatchMismatch.into());
    }
    let rows = batch.rows;
    if rows == 0 {
        return Ok(true);
    }
    if plan.agg.is_some() {
        if !agg.integral() {
            return Ok(false);
        }
        if dialect == Dialect::Sqlite && i64::try_from(agg.int_sum).is_err() {
            return Ok(false);
        }
    }
    // SQLite normalizes input NaN reals to NULL (`read`); bail to scalar if any input lane is NaN
    // so input slots remain untouched.
    if dialect == Dialect::Sqlite {
        for slot in 0..plan.inputs {
            if plan.types.get(slot) == Some(&ColumnType::Real) {
                let (vals, nulls) = batch.slot_slices(slot).ok_or(PlanError::SizeOverflow)?;
                let (vc, vr) = vals.as_chunks::<4>();
                let (nc, nr) = nulls.as_chunks::<4>();
                for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in vc.iter().zip(nc.iter()) {
                    if (n0 == 0 && f64::from_bits(v0).is_nan())
                        || (n1 == 0 && f64::from_bits(v1).is_nan())
                        || (n2 == 0 && f64::from_bits(v2).is_nan())
                        || (n3 == 0 && f64::from_bits(v3).is_nan())
                    {
                        return Ok(false);
                    }
                }
                for (&v, &n) in vr.iter().zip(nr.iter()) {
                    if n == 0 && f64::from_bits(v).is_nan() {
                        return Ok(false);
                    }
                }
            }
        }
    }

    for (op_idx, &op) in plan.ops.iter().enumerate() {
        let dst = plan
            .inputs
            .checked_add(op_idx)
            .ok_or(PlanError::SizeOverflow)?;
        let dst_start = dst.checked_mul(rows).ok_or(PlanError::SizeOverflow)?;
        let (v_before, v_from_dst) = batch
            .values
            .split_at_mut_checked(dst_start)
            .ok_or(PlanError::SizeOverflow)?;
        let (n_before, n_from_dst) = batch
            .nulls
            .split_at_mut_checked(dst_start)
            .ok_or(PlanError::SizeOverflow)?;
        let dv = v_from_dst.get_mut(..rows).ok_or(PlanError::SizeOverflow)?;
        let dn = n_from_dst.get_mut(..rows).ok_or(PlanError::SizeOverflow)?;

        let read_slot = |slot: u16| -> Result<(&[u64], &[u8]), KernelError> {
            let start = usize::from(slot)
                .checked_mul(rows)
                .ok_or(PlanError::SizeOverflow)?;
            let end = start.checked_add(rows).ok_or(PlanError::SizeOverflow)?;
            let v = v_before.get(start..end).ok_or(PlanError::SizeOverflow)?;
            let n = n_before.get(start..end).ok_or(PlanError::SizeOverflow)?;
            Ok((v, n))
        };

        let ok = match op {
            Op::Imm(v) => {
                dv.fill(v.cast_unsigned());
                dn.fill(0);
                true
            }
            Op::IntArith(arith_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_int_arith(arith_op, av, an, bv, bn, dv, dn)
            }
            Op::Int4Arith(arith_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_int4_arith(arith_op, av, an, bv, bn, dv, dn)
            }
            Op::RealArith(arith_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_real_arith(arith_op, av, an, bv, bn, dv, dn)
            }
            Op::IntCmp(cmp_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_int_cmp(cmp_op, av, an, bv, bn, dv, dn);
                true
            }
            Op::Int4Cmp(cmp_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_int4_cmp(cmp_op, av, an, bv, bn, dv, dn)
            }
            Op::RealCmp(cmp_op, a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_real_cmp(cmp_op, av, an, bv, bn, dv, dn)
            }
            Op::Neg(a) => {
                let (av, an) = read_slot(a)?;
                simd_int_neg(av, an, dv, dn)
            }
            Op::Int4Neg(a) => {
                let (av, an) = read_slot(a)?;
                simd_int4_neg(av, an, dv, dn)
            }
            Op::RealNeg(a) => {
                let (av, an) = read_slot(a)?;
                simd_real_neg(av, an, dv, dn)
            }
            Op::And(a, b) => {
                let (av, an) = read_slot(a)?;
                let (bv, bn) = read_slot(b)?;
                simd_and3(av, an, bv, bn, dv, dn);
                true
            }
        };
        if !ok {
            return Ok(false);
        }
    }

    if let Some(AggWhere { pred, val }) = plan.agg {
        let (pv, pn) = batch
            .slot_slices(usize::from(pred))
            .ok_or(PlanError::SizeOverflow)?;
        let (vv, vn) = batch
            .slot_slices(usize::from(val))
            .ok_or(PlanError::SizeOverflow)?;
        let out = simd_agg_where_i64(pv, pn, vv, vn);
        const I64_BOUND: u64 = 1u64 << 63;
        let new_sum = match dialect {
            Dialect::Sqlite => {
                let Ok(carried) = i64::try_from(agg.int_sum) else {
                    return Ok(false);
                };
                if carried.unsigned_abs().saturating_add(out.abs_sum) >= I64_BOUND {
                    return Ok(false);
                }
                i128::from(carried.wrapping_add(out.sum))
            }
            Dialect::Postgres => {
                if out.abs_sum >= I64_BOUND {
                    return Ok(false);
                }
                let Some(total) = agg.int_sum.checked_add(i128::from(out.sum)) else {
                    return Ok(false);
                };
                total
            }
        };
        let Some(new_cstar) = agg.count_star.checked_add(out.count_star) else {
            return Ok(false);
        };
        let Some(new_cnt) = agg.count.checked_add(out.count) else {
            return Ok(false);
        };
        agg.int_sum = new_sum;
        agg.count_star = new_cstar;
        agg.count = new_cnt;
        if out.count > 0 {
            let (lo, hi) = (Cell::Int(out.min), Cell::Int(out.max));
            if agg.min == Cell::Null || numeric_cmp(lo, agg.min) == Some(Ordering::Less) {
                agg.min = lo;
            }
            if agg.max == Cell::Null || numeric_cmp(hi, agg.max) == Some(Ordering::Greater) {
                agg.max = hi;
            }
        }
    }
    Ok(true)
}

fn collect_batch_slots(batch: &Batch, out_slots: &[usize]) -> Result<Vec<Cell>, KernelError> {
    if out_slots.is_empty() {
        return Ok(Vec::new());
    }
    let out_len = batch
        .rows
        .checked_mul(out_slots.len())
        .ok_or(PlanError::SizeOverflow)?;
    let mut out = Vec::new();
    out.try_reserve_exact(out_len)
        .map_err(|_| PlanError::SizeOverflow)?;
    for row in 0..batch.rows {
        for &slot in out_slots {
            out.push(batch.cell(slot, row));
        }
    }
    Ok(out)
}

/// Runs Tier 0 over `batch`, preferring the 4-wide portable SIMD kernel and falling back to
/// `eval_tier0_row` on edge cases (overflow, NaN, div-by-zero).
fn run_tier0_slots_simd(
    plan: &KernelPlan,
    batch: &mut Batch,
    dialect: Dialect,
    agg: &mut AggState,
    out_slots: &[usize],
    stats: &TierStats,
) -> Result<Vec<Cell>, KernelError> {
    if try_run_tier0_simd(plan, batch, dialect, agg)? {
        TierStats::bump(&stats.tier0_simd_execs);
        return collect_batch_slots(batch, out_slots);
    }
    run_tier0_slots(plan, batch, dialect, agg, out_slots)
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
    match plan.output() {
        Some((slot, _)) => run_tier0_slots(plan, batch, dialect, agg, &[slot]),
        None => run_tier0_slots(plan, batch, dialect, agg, &[]),
    }
}

/// Tier 0 over an explicit set of output slots, emitted row-major (`rows * out_slots.len()`).
pub fn run_tier0_slots(
    plan: &KernelPlan,
    batch: &Batch,
    dialect: Dialect,
    agg: &mut AggState,
    out_slots: &[usize],
) -> Result<Vec<Cell>, KernelError> {
    if !batch.fits(plan) {
        return Err(PlanError::BatchMismatch.into());
    }
    let out_len = batch
        .rows
        .checked_mul(out_slots.len())
        .ok_or(PlanError::SizeOverflow)?;
    let mut regs: Vec<Cell> = Vec::new();
    regs.try_reserve_exact(plan.slots())
        .map_err(|_| PlanError::SizeOverflow)?;
    let mut out = Vec::new();
    out.try_reserve_exact(out_len)
        .map_err(|_| PlanError::SizeOverflow)?;
    for row in 0..batch.rows {
        eval_tier0_row(plan, batch, row, dialect, agg, &mut regs)?;
        for &slot in out_slots {
            out.push(regs.get(slot).copied().unwrap_or(Cell::Null));
        }
    }
    Ok(out)
}

/// Evaluates only `plan.ops` for a single row of `batch` into `regs` (without folding `plan.agg`),
/// so callers driving VDBE's own aggregate accumulators (`op_agg_step_slow`) preserve exact
/// deferred `SUM` overflow-and-float-promotion semantics.
pub(crate) fn eval_tier0_ops_row(
    plan: &KernelPlan,
    batch: &Batch,
    row: usize,
    dialect: Dialect,
    regs: &mut Vec<Cell>,
) -> Result<(), KernelError> {
    regs.clear();
    for slot in 0..plan.inputs {
        regs.push(read(dialect, batch.cell(slot, row)));
    }
    for op in &plan.ops {
        let reg = |slot: u16| regs.get(usize::from(slot)).copied().unwrap_or(Cell::Null);
        let cell = match *op {
            Op::Imm(v) => Cell::Int(v),
            Op::IntArith(op, a, b) | Op::RealArith(op, a, b) => arith(dialect, op, reg(a), reg(b))?,
            Op::Int4Arith(op, a, b) => int4_arith(dialect, op, reg(a), reg(b))?,
            Op::IntCmp(op, a, b) | Op::RealCmp(op, a, b) => compare(dialect, op, reg(a), reg(b)),
            Op::Int4Cmp(op, a, b) => int4_compare(op, reg(a), reg(b))?,
            Op::Neg(a) | Op::RealNeg(a) => negate(dialect, reg(a))?,
            Op::Int4Neg(a) => int4_negate(reg(a))?,
            Op::And(a, b) => and3(reg(a), reg(b)),
        };
        regs.push(cell);
    }
    Ok(())
}

/// Evaluates a single row of `batch` on Tier 0 into `regs`, folding `plan.agg` into `agg`.
pub(crate) fn eval_tier0_row(
    plan: &KernelPlan,
    batch: &Batch,
    row: usize,
    dialect: Dialect,
    agg: &mut AggState,
    regs: &mut Vec<Cell>,
) -> Result<(), KernelError> {
    eval_tier0_ops_row(plan, batch, row, dialect, regs)?;
    if let Some(AggWhere { pred, val }) = plan.agg {
        let reg = |slot: u16| regs.get(usize::from(slot)).copied().unwrap_or(Cell::Null);
        agg.add(dialect, reg(pred), reg(val))?;
    }
    Ok(())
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
        let int4_arith_stencil = |op: ArithOp| match op {
            ArithOp::Add => &set.i4add,
            ArithOp::Sub => &set.i4sub,
            ArithOp::Mul => &set.i4mul,
            ArithOp::Div => &set.i4div,
        };
        match *op {
            Op::Imm(v) => (&set.imm, [dst, 0, 0, v.cast_unsigned()]),
            Op::IntArith(op, a, b) => (arith(op, true), [dst, slot_operand(a), slot_operand(b), 0]),
            Op::Int4Arith(op, a, b) => (
                int4_arith_stencil(op),
                [dst, slot_operand(a), slot_operand(b), 0],
            ),
            Op::RealArith(op, a, b) => {
                (arith(op, false), [dst, slot_operand(a), slot_operand(b), 0])
            }
            Op::IntCmp(op, a, b) => (
                set.icmp.get(op),
                [
                    dst,
                    slot_operand(a),
                    slot_operand(b),
                    cond_operand(isa, op, false),
                ],
            ),
            Op::Int4Cmp(op, a, b) => (
                set.i4cmp.get(op),
                [
                    dst,
                    slot_operand(a),
                    slot_operand(b),
                    cond_operand(isa, op, false),
                ],
            ),
            Op::RealCmp(op, a, b) => (
                set.fcmp.get(op),
                [
                    dst,
                    slot_operand(a),
                    slot_operand(b),
                    cond_operand(isa, op, true),
                ],
            ),
            Op::Neg(a) => (&set.ineg, [dst, slot_operand(a), 0, 0]),
            Op::Int4Neg(a) => (&set.i4neg, [dst, slot_operand(a), 0, 0]),
            Op::RealNeg(a) => (&set.fneg, [dst, slot_operand(a), 0, 0]),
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

/// Execution tier selection policy for [`Executor`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TierPolicy {
    /// Start on Tier 0 and promote to Tier 1 once cumulative interpreted time reaches the
    /// measured stitch cost (`should_promote_to_stencil`).
    #[default]
    Adaptive,
    /// Always run on Tier 0; never stitch or call Tier-1 machine code.
    ForceTier0,
    /// Compile and invoke Tier 1 immediately on the first batch (still falling back cleanly to
    /// Tier 0 on deopt or if executable memory is unavailable).
    ForceTier1,
}

impl TierPolicy {
    fn to_u8(self) -> u8 {
        match self {
            TierPolicy::Adaptive => 0,
            TierPolicy::ForceTier0 => 1,
            TierPolicy::ForceTier1 => 2,
        }
    }

    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => TierPolicy::ForceTier0,
            2 => TierPolicy::ForceTier1,
            _ => TierPolicy::Adaptive,
        }
    }
}

/// Non-vacuity counters: what each tier actually did.
#[derive(Debug, Default)]
pub struct TierStats {
    pub tier0_execs: AtomicU64,
    /// Tier-0 batches executed via portable 4-wide vectorized SIMD loops (all 5 targets).
    pub tier0_simd_execs: AtomicU64,
    pub tier1_compiled: AtomicU64,
    pub tier1_execs: AtomicU64,
    pub tier0_fallbacks: AtomicU64,
    pub evictions: AtomicU64,
    /// Tier-1 runs that stopped at an overflow, zero divisor or non-finite value.
    pub deopts: AtomicU64,
    /// Leaf batches executed by `leaf_batch/fused.rs` through the vectorized SIMD / copy-and-patch path.
    pub fused_leaf_batches: AtomicU64,
    /// Rows processed by `leaf_batch/fused.rs` through the vectorized SIMD / copy-and-patch path.
    pub fused_leaf_rows: AtomicU64,
    /// Leaf batches where `leaf_batch/fused.rs` invoked a `copy_patch` compiled/SIMD kernel.
    pub fused_leaf_copy_patch_execs: AtomicU64,
    /// Leaf batches where `leaf_batch/fused.rs` ran a portable vectorized SIMD aggregate kernel.
    pub fused_leaf_simd_agg_execs: AtomicU64,
    /// Heap reallocations of reusable batch buffers inside `leaf_batch/fused.rs` after warmup.
    pub fused_leaf_batch_reallocs: AtomicU64,
    /// Rows decoded directly from raw B-tree leaf payloads into `copy_patch::Batch` (zero `LeafBatch`).
    pub fused_leaf_direct_decode_rows: AtomicU64,
    /// Rows decoded via the cached uniform-header zero-varint-loop fast path.
    pub fused_leaf_direct_decode_fast_hits: AtomicU64,
    /// Rows whose payload-only columns were skipped by predicate-first late materialization.
    pub fused_leaf_late_mat_skipped_rows: AtomicU64,
}

/// Point-in-time snapshot of [`TierStats`] counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TierStatsSnapshot {
    pub tier0_execs: u64,
    pub tier0_simd_execs: u64,
    pub tier1_compiled: u64,
    pub tier1_execs: u64,
    pub tier0_fallbacks: u64,
    pub evictions: u64,
    pub deopts: u64,
    pub fused_leaf_batches: u64,
    pub fused_leaf_rows: u64,
    pub fused_leaf_copy_patch_execs: u64,
    pub fused_leaf_simd_agg_execs: u64,
    pub fused_leaf_batch_reallocs: u64,
    pub fused_leaf_direct_decode_rows: u64,
    pub fused_leaf_direct_decode_fast_hits: u64,
    pub fused_leaf_late_mat_skipped_rows: u64,
}

impl TierStats {
    pub(crate) fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn add(counter: &AtomicU64, delta: u64) {
        counter.fetch_add(delta, AtomicOrdering::Relaxed);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(AtomicOrdering::Relaxed)
    }

    pub fn snapshot(&self) -> TierStatsSnapshot {
        TierStatsSnapshot {
            tier0_execs: Self::get(&self.tier0_execs),
            tier0_simd_execs: Self::get(&self.tier0_simd_execs),
            tier1_compiled: Self::get(&self.tier1_compiled),
            tier1_execs: Self::get(&self.tier1_execs),
            tier0_fallbacks: Self::get(&self.tier0_fallbacks),
            evictions: Self::get(&self.evictions),
            deopts: Self::get(&self.deopts),
            fused_leaf_batches: Self::get(&self.fused_leaf_batches),
            fused_leaf_rows: Self::get(&self.fused_leaf_rows),
            fused_leaf_copy_patch_execs: Self::get(&self.fused_leaf_copy_patch_execs),
            fused_leaf_simd_agg_execs: Self::get(&self.fused_leaf_simd_agg_execs),
            fused_leaf_batch_reallocs: Self::get(&self.fused_leaf_batch_reallocs),
            fused_leaf_direct_decode_rows: Self::get(&self.fused_leaf_direct_decode_rows),
            fused_leaf_direct_decode_fast_hits: Self::get(&self.fused_leaf_direct_decode_fast_hits),
            fused_leaf_late_mat_skipped_rows: Self::get(&self.fused_leaf_late_mat_skipped_rows),
        }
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
    policy: AtomicU8,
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

/// Explicit tier state of a streaming [`ScanSession`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionMode {
    ForcedTier0,
    Interpreting { interp_ns: u64 },
    Compiled(CompiledKernel),
    Fallback,
}

/// Stateful streaming driver for running a [`KernelPlan`] batch-by-batch through [`Executor`]
/// with mid-scan ski-rental promotion (`S9.1.2`) and reusable [`Batch`] buffers.
pub struct ScanSession<'a> {
    executor: &'a Executor,
    plan: &'a KernelPlan,
    dialect: Dialect,
    agg: AggState,
    mode: SessionMode,
    promoted_at: Option<usize>,
    batches_run: usize,
}

impl<'a> ScanSession<'a> {
    pub fn new(
        executor: &'a Executor,
        plan: &'a KernelPlan,
        dialect: Dialect,
        calibrate_if_adaptive: bool,
    ) -> Self {
        Self::with_carry(executor, plan, dialect, 0, None, calibrate_if_adaptive)
    }

    /// Starts a streaming session carrying prior interpreted time and/or a cached compiled kernel
    /// across repeated executions of a prepared statement.
    pub fn with_carry(
        executor: &'a Executor,
        plan: &'a KernelPlan,
        dialect: Dialect,
        initial_interp_ns: u64,
        cached_kernel: Option<CompiledKernel>,
        calibrate_if_adaptive: bool,
    ) -> Self {
        let policy = executor.tier_policy();
        let mode = match policy {
            TierPolicy::ForceTier0 => SessionMode::ForcedTier0,
            TierPolicy::ForceTier1 => {
                if executor.arena.is_err() || executor.isa.is_none() {
                    SessionMode::Fallback
                } else if let Some(k) = cached_kernel.filter(|k| k.plan == plan.id) {
                    SessionMode::Compiled(k)
                } else {
                    match executor.compile(plan) {
                        Ok(k) => SessionMode::Compiled(k),
                        Err(_) => SessionMode::Fallback,
                    }
                }
            }
            TierPolicy::Adaptive => {
                if executor.arena.is_err() || executor.isa.is_none() {
                    SessionMode::Fallback
                } else {
                    if calibrate_if_adaptive {
                        if let Err(err) = executor.calibrate_stitch_if_unmeasured() {
                            tracing::debug!(
                                error = ?err,
                                "jit stitch calibration unavailable; keeping Tier 0 fallback"
                            );
                        }
                    }
                    if let Some(k) = cached_kernel.filter(|k| k.plan == plan.id) {
                        SessionMode::Compiled(k)
                    } else {
                        SessionMode::Interpreting {
                            interp_ns: initial_interp_ns,
                        }
                    }
                }
            }
        };
        let promoted_at = match mode {
            SessionMode::Compiled(_) if policy == TierPolicy::ForceTier1 => Some(0),
            _ => None,
        };
        Self {
            executor,
            plan,
            dialect,
            agg: AggState::default(),
            mode,
            promoted_at,
            batches_run: 0,
        }
    }

    /// Runs `batch`, returning row-major cells for `out_slots` and folding `plan.agg` into `self.agg`.
    pub fn step_batch_slots(
        &mut self,
        batch: &mut Batch,
        out_slots: &[usize],
    ) -> Result<Vec<Cell>, KernelError> {
        let index = self.batches_run;
        self.batches_run = self.batches_run.saturating_add(1);
        if let SessionMode::Interpreting { interp_ns } = self.mode {
            if should_promote_to_stencil(interp_ns, self.executor.measured_stitch_ns()) {
                match self.executor.compile(self.plan) {
                    Ok(k) => {
                        self.mode = SessionMode::Compiled(k);
                        self.promoted_at = Some(index);
                    }
                    Err(_) => {
                        self.mode = SessionMode::Fallback;
                    }
                }
            }
        }
        match self.mode {
            SessionMode::ForcedTier0 => {
                TierStats::bump(&self.executor.stats.tier0_execs);
                run_tier0_slots_simd(
                    self.plan,
                    batch,
                    self.dialect,
                    &mut self.agg,
                    out_slots,
                    &self.executor.stats,
                )
            }
            SessionMode::Fallback => {
                TierStats::bump(&self.executor.stats.tier0_fallbacks);
                TierStats::bump(&self.executor.stats.tier0_execs);
                run_tier0_slots_simd(
                    self.plan,
                    batch,
                    self.dialect,
                    &mut self.agg,
                    out_slots,
                    &self.executor.stats,
                )
            }
            SessionMode::Interpreting { interp_ns } => {
                let started = Instant::now();
                TierStats::bump(&self.executor.stats.tier0_execs);
                let out = run_tier0_slots_simd(
                    self.plan,
                    batch,
                    self.dialect,
                    &mut self.agg,
                    out_slots,
                    &self.executor.stats,
                )?;
                let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                self.mode = SessionMode::Interpreting {
                    interp_ns: interp_ns.saturating_add(ns.max(1)),
                };
                Ok(out)
            }
            SessionMode::Compiled(kernel) => {
                let first = self.executor.pin(&kernel).and_then(|p| {
                    p.run_slots(self.plan, batch, self.dialect, &mut self.agg, out_slots)
                });
                match first {
                    Ok(Tier1Run::Ran(out)) => Ok(out),
                    Ok(Tier1Run::Deopt { .. }) => {
                        TierStats::bump(&self.executor.stats.tier0_execs);
                        run_tier0_slots(self.plan, batch, self.dialect, &mut self.agg, out_slots)
                    }
                    Err(CodeArenaError::Stale) => match self.executor.compile(self.plan) {
                        Ok(fresh) => {
                            self.mode = SessionMode::Compiled(fresh);
                            let retry = self.executor.pin(&fresh).and_then(|p| {
                                p.run_slots(
                                    self.plan,
                                    batch,
                                    self.dialect,
                                    &mut self.agg,
                                    out_slots,
                                )
                            });
                            match retry {
                                Ok(Tier1Run::Ran(out)) => Ok(out),
                                Ok(Tier1Run::Deopt { .. }) => {
                                    TierStats::bump(&self.executor.stats.tier0_execs);
                                    run_tier0_slots(
                                        self.plan,
                                        batch,
                                        self.dialect,
                                        &mut self.agg,
                                        out_slots,
                                    )
                                }
                                Err(_) => {
                                    TierStats::bump(&self.executor.stats.tier0_fallbacks);
                                    TierStats::bump(&self.executor.stats.tier0_execs);
                                    run_tier0_slots_simd(
                                        self.plan,
                                        batch,
                                        self.dialect,
                                        &mut self.agg,
                                        out_slots,
                                        &self.executor.stats,
                                    )
                                }
                            }
                        }
                        Err(_) => {
                            TierStats::bump(&self.executor.stats.tier0_fallbacks);
                            TierStats::bump(&self.executor.stats.tier0_execs);
                            run_tier0_slots_simd(
                                self.plan,
                                batch,
                                self.dialect,
                                &mut self.agg,
                                out_slots,
                                &self.executor.stats,
                            )
                        }
                    },
                    Err(_) => {
                        TierStats::bump(&self.executor.stats.tier0_fallbacks);
                        TierStats::bump(&self.executor.stats.tier0_execs);
                        run_tier0_slots_simd(
                            self.plan,
                            batch,
                            self.dialect,
                            &mut self.agg,
                            out_slots,
                            &self.executor.stats,
                        )
                    }
                }
            }
        }
    }

    /// Runs `batch` in place into `batch`'s own output slots with zero heap allocations.
    /// Returns [`InPlaceOutcome::Ran`] when the batch succeeded on Tier 1 or portable 4-wide SIMD
    /// Tier 0, or [`InPlaceOutcome::NeedScalar`] (leaving `self.agg` untouched) when an edge case
    /// requires exact row-at-a-time `eval_tier0_row`.
    pub(crate) fn step_batch_in_place(
        &mut self,
        batch: &mut Batch,
    ) -> Result<InPlaceOutcome, KernelError> {
        let index = self.batches_run;
        self.batches_run = self.batches_run.saturating_add(1);
        if let SessionMode::Interpreting { interp_ns } = self.mode {
            if should_promote_to_stencil(interp_ns, self.executor.measured_stitch_ns()) {
                match self.executor.compile(self.plan) {
                    Ok(k) => {
                        self.mode = SessionMode::Compiled(k);
                        self.promoted_at = Some(index);
                    }
                    Err(_) => {
                        self.mode = SessionMode::Fallback;
                    }
                }
            }
        }
        let run_simd_tier0 =
            |batch: &mut Batch, agg: &mut AggState| -> Result<InPlaceOutcome, KernelError> {
                TierStats::bump(&self.executor.stats.tier0_execs);
                if try_run_tier0_simd(self.plan, batch, self.dialect, agg)? {
                    TierStats::bump(&self.executor.stats.tier0_simd_execs);
                    Ok(InPlaceOutcome::Ran)
                } else {
                    Ok(InPlaceOutcome::NeedScalar)
                }
            };
        match self.mode {
            SessionMode::ForcedTier0 => run_simd_tier0(batch, &mut self.agg),
            SessionMode::Fallback => {
                TierStats::bump(&self.executor.stats.tier0_fallbacks);
                run_simd_tier0(batch, &mut self.agg)
            }
            SessionMode::Interpreting { interp_ns } => {
                let started = Instant::now();
                let outcome = run_simd_tier0(batch, &mut self.agg)?;
                let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                self.mode = SessionMode::Interpreting {
                    interp_ns: interp_ns.saturating_add(ns.max(1)),
                };
                Ok(outcome)
            }
            SessionMode::Compiled(kernel) => {
                let first = self
                    .executor
                    .pin(&kernel)
                    .and_then(|p| p.run_in_place(self.plan, batch, self.dialect, &mut self.agg));
                match first {
                    Ok(outcome) => Ok(outcome),
                    Err(CodeArenaError::Stale) => match self.executor.compile(self.plan) {
                        Ok(fresh) => {
                            self.mode = SessionMode::Compiled(fresh);
                            match self.executor.pin(&fresh).and_then(|p| {
                                p.run_in_place(self.plan, batch, self.dialect, &mut self.agg)
                            }) {
                                Ok(outcome) => Ok(outcome),
                                Err(_) => {
                                    TierStats::bump(&self.executor.stats.tier0_fallbacks);
                                    run_simd_tier0(batch, &mut self.agg)
                                }
                            }
                        }
                        Err(_) => {
                            TierStats::bump(&self.executor.stats.tier0_fallbacks);
                            run_simd_tier0(batch, &mut self.agg)
                        }
                    },
                    Err(_) => {
                        TierStats::bump(&self.executor.stats.tier0_fallbacks);
                        run_simd_tier0(batch, &mut self.agg)
                    }
                }
            }
        }
    }

    /// Runs `batch` accumulating `plan.agg` only, allocating no output column buffer.
    pub fn step_batch_agg(&mut self, batch: &mut Batch) -> Result<(), KernelError> {
        let _ = self.step_batch_slots(batch, &[])?;
        Ok(())
    }

    /// Runs `batch` returning the plan's default output column (`plan.output()`).
    pub fn step_batch(&mut self, batch: &mut Batch) -> Result<Vec<Cell>, KernelError> {
        match self.plan.output() {
            Some((slot, _)) => self.step_batch_slots(batch, &[slot]),
            None => self.step_batch_slots(batch, &[]),
        }
    }

    pub fn finish(&self) -> AggValues {
        self.agg.finish(self.dialect)
    }

    pub fn clear_agg(&mut self) {
        self.agg = AggState::default();
    }

    pub(crate) fn set_carried_int_sum(&mut self, sum: i64) {
        self.agg.set_carried_int_sum(sum);
    }

    pub(crate) fn agg_state(&self) -> &AggState {
        &self.agg
    }

    pub fn promoted_at(&self) -> Option<usize> {
        self.promoted_at
    }

    pub fn cumulative_interp_ns(&self) -> u64 {
        match self.mode {
            SessionMode::Interpreting { interp_ns } => interp_ns,
            _ => 0,
        }
    }

    pub fn compiled_kernel(&self) -> Option<CompiledKernel> {
        match self.mode {
            SessionMode::Compiled(k) => Some(k),
            _ => None,
        }
    }

    pub(crate) fn batches_run(&self) -> usize {
        self.batches_run
    }

    pub(crate) fn set_batches_run(&mut self, batches_run: usize) {
        self.batches_run = batches_run;
    }
}

impl std::fmt::Debug for Executor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Executor")
            .field("isa", &self.isa)
            .field("policy", &self.tier_policy())
            .field("measured_stitch_ns", &self.measured_stitch_ns())
            .field("stats", &self.stats.snapshot())
            .finish()
    }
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
            policy: AtomicU8::new(TierPolicy::Adaptive.to_u8()),
        }
    }

    /// Hardware-derived W^X code arena budget: fits the machine's L2 cache (or slab alignment),
    /// guarantees at least one slot per worker core so every core can pin a kernel concurrently,
    /// stays within one worker's memory share, and aligns to whole OS pages.
    pub fn default_arena_budget_bytes() -> usize {
        match crate::storage::machine_profile::MachineProfile::current() {
            Ok(profile) => {
                let page = profile.os_page_bytes.max(1);
                let per_core = profile.worker_slot_count().saturating_mul(page);
                let target = profile
                    .l2_bytes
                    .map(std::num::NonZeroUsize::get)
                    .unwrap_or_else(|| profile.slab_align_bytes());
                let share = usize::try_from(profile.worker_memory_bytes()).unwrap_or(usize::MAX);
                let bounded = target.max(per_core).min(share.max(page));
                let pages = bounded.checked_div(page).unwrap_or(1).max(1);
                pages.saturating_mul(page)
            }
            Err(_) => crate::storage::versioned::memory::os_page_size().unwrap_or(0),
        }
    }

    /// Hardware-derived batch row count: fits one `Batch` (`slots * (u64 + u8)` bytes) inside a
    /// core's L1 data cache (falling back to one OS page), clamped to at least one row.
    pub fn l1_batch_rows(slots: usize) -> usize {
        let cell_bytes = std::mem::size_of::<u64>().saturating_add(std::mem::size_of::<u8>());
        let row_bytes = slots.max(1).saturating_mul(cell_bytes);
        let cache_bytes = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| {
                p.l1d_bytes
                    .map(std::num::NonZeroUsize::get)
                    .or(Some(p.os_page_bytes))
            })
            .unwrap_or_else(|| {
                crate::storage::versioned::memory::os_page_size().unwrap_or(row_bytes)
            });
        cache_bytes.checked_div(row_bytes).unwrap_or(1).max(1)
    }

    /// Hardware-derived L2 batch row count: fits one `Batch` (`slots * (u64 + u8)` bytes) inside
    /// a core's L2 cache (`MachineProfile::l2_bytes`, falling back to `l1d_bytes` / OS page size),
    /// bounded by `memory_budget_bytes`. Returns `0` when `memory_budget_bytes` cannot fit even
    /// one row.
    pub fn l2_batch_rows(slots: usize, memory_budget_bytes: usize) -> usize {
        let cell_bytes = std::mem::size_of::<u64>().saturating_add(std::mem::size_of::<u8>());
        let row_bytes = slots.max(1).saturating_mul(cell_bytes);
        let cache_bytes = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| {
                p.l2_bytes
                    .or(p.l1d_bytes)
                    .map(std::num::NonZeroUsize::get)
                    .or(Some(p.os_page_bytes))
            })
            .unwrap_or_else(|| {
                crate::storage::versioned::memory::os_page_size().unwrap_or(row_bytes)
            });
        let bounded = cache_bytes.min(memory_budget_bytes);
        bounded.checked_div(row_bytes).unwrap_or(0)
    }

    pub fn tier_policy(&self) -> TierPolicy {
        TierPolicy::from_u8(self.policy.load(AtomicOrdering::Relaxed))
    }

    pub fn set_tier_policy(&self, policy: TierPolicy) {
        self.policy.store(policy.to_u8(), AtomicOrdering::Relaxed);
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

    /// Measures one real hardware stitch into the arena if `measured_stitch_ns` is still 0,
    /// without bumping user-visible `tier1_compiled` / `evictions` counters.
    pub fn calibrate_stitch_if_unmeasured(&self) -> Result<u64, CodeArenaError> {
        let existing = self.measured_stitch_ns();
        if existing > 0 {
            return Ok(existing);
        }
        if self.tier_policy() == TierPolicy::ForceTier0 {
            return Ok(0);
        }
        let arena = self.arena.as_ref().map_err(|e| *e)?;
        let isa = self.isa.ok_or(CodeArenaError::Unsupported)?;
        let probe = KernelPlan::new(&[ColumnType::Int], vec![Op::Imm(0)], None).map_err(|_| {
            CodeArenaError::ProgramTooLarge {
                len: usize::MAX,
                slot_bytes: arena.slot_bytes(),
            }
        })?;
        let started = Instant::now();
        let len = stitched_len(&probe, isa).map_err(|_| CodeArenaError::ProgramTooLarge {
            len: usize::MAX,
            slot_bytes: arena.slot_bytes(),
        })?;
        let _ = arena.install(len, probe.slots(), |slot| {
            stitch_into(&probe, isa, slot).map(|_| ()).map_err(|_| {
                CodeArenaError::ProgramTooLarge {
                    len,
                    slot_bytes: arena.slot_bytes(),
                }
            })
        })?;
        let ns = u64::try_from(started.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .max(1);
        let _ = self.measured_stitch_ns.compare_exchange(
            0,
            ns,
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        );
        Ok(self.measured_stitch_ns())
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
        let run_t0 = |batch: &mut Batch, agg: &mut AggState| -> Result<Vec<Cell>, KernelError> {
            TierStats::bump(&self.stats.tier0_execs);
            match plan.output() {
                Some((slot, _)) => {
                    run_tier0_slots_simd(plan, batch, dialect, agg, &[slot], &self.stats)
                }
                None => run_tier0_slots_simd(plan, batch, dialect, agg, &[], &self.stats),
            }
        };
        if self.tier_policy() == TierPolicy::ForceTier0 {
            return run_t0(batch, agg);
        }
        let tier1 = match kernel {
            Some(kernel) => self
                .pin(kernel)
                .and_then(|pinned| pinned.run(plan, batch, dialect, agg)),
            None => Err(CodeArenaError::Unsupported),
        };
        match tier1 {
            Ok(Tier1Run::Ran(out)) => return Ok(out),
            Ok(Tier1Run::Deopt { .. }) => {
                TierStats::bump(&self.stats.tier0_execs);
                return run_tier0(plan, batch, dialect, agg);
            }
            Err(_) => TierStats::bump(&self.stats.tier0_fallbacks),
        }
        run_t0(batch, agg)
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
        let mut session = ScanSession::new(self, plan, dialect, false);
        let mut column = Vec::new();
        for batch in batches.iter_mut() {
            let out = session.step_batch(batch)?;
            column.extend(out);
        }
        Ok(ScanOutcome {
            column,
            agg: session.finish(),
            promoted_at: session.promoted_at(),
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
        match plan.output() {
            Some((slot, _)) => self.run_slots(plan, batch, dialect, agg, &[slot]),
            None => self.run_slots(plan, batch, dialect, agg, &[]),
        }
    }

    /// Executes the pinned kernel frame directly on `batch`, folding `plan.agg` into `agg`.
    /// Returns `Ok(None)` when the batch succeeded, or `Ok(Some(fault_row))` on deopt (leaving
    /// `agg` untouched).
    fn exec_frame(
        &self,
        plan: &KernelPlan,
        batch: &mut Batch,
        dialect: Dialect,
        agg: &mut AggState,
    ) -> Result<Option<u64>, CodeArenaError> {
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
            return Ok(Some(0));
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
            return Ok(Some(frame.fault_row));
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
                return Ok(Some(frame.rows));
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
        Ok(None)
    }

    /// Runs the pinned kernel in place on `batch` without allocating an output `Vec<Cell>`.
    pub(crate) fn run_in_place(
        &self,
        plan: &KernelPlan,
        batch: &mut Batch,
        dialect: Dialect,
        agg: &mut AggState,
    ) -> Result<InPlaceOutcome, CodeArenaError> {
        match self.exec_frame(plan, batch, dialect, agg)? {
            None => Ok(InPlaceOutcome::Ran),
            Some(_) => Ok(InPlaceOutcome::NeedScalar),
        }
    }

    /// Runs the pinned kernel on `batch`, collecting row-major cells for `out_slots`.
    pub fn run_slots(
        &self,
        plan: &KernelPlan,
        batch: &mut Batch,
        dialect: Dialect,
        agg: &mut AggState,
        out_slots: &[usize],
    ) -> Result<Tier1Run, CodeArenaError> {
        if let Some(row) = self.exec_frame(plan, batch, dialect, agg)? {
            return Ok(Tier1Run::Deopt { row });
        }
        if out_slots.is_empty() {
            return Ok(Tier1Run::Ran(Vec::new()));
        }
        let total =
            batch
                .rows
                .checked_mul(out_slots.len())
                .ok_or(CodeArenaError::FrameTooSmall {
                    needed: usize::MAX,
                    given: 0,
                })?;
        let mut out = Vec::new();
        out.try_reserve_exact(total)
            .map_err(|_| CodeArenaError::FrameTooSmall {
                needed: total,
                given: 0,
            })?;
        for row in 0..batch.rows {
            for &slot in out_slots {
                out.push(batch.cell(slot, row));
            }
        }
        Ok(Tier1Run::Ran(out))
    }
}

/// Recognized PostgreSQL built-in operator family mapped directly onto `copy_patch` stencils.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgProcOp {
    Int8Neg,
    Int8Arith(ArithOp),
    Int8Cmp(CmpOp),
    Int4Neg,
    Int4Arith(ArithOp),
    Int4Cmp(CmpOp),
    Float8Neg,
    Float8Arith(ArithOp),
    Float8Cmp(CmpOp),
}

/// Maps a PostgreSQL `pg_proc.prosrc` name to its `copy_patch` stencil operation.
fn classify_pg_proc_src(src: &str) -> Option<PgProcOp> {
    match src {
        "int8um" => Some(PgProcOp::Int8Neg),
        "int8pl" => Some(PgProcOp::Int8Arith(ArithOp::Add)),
        "int8mi" => Some(PgProcOp::Int8Arith(ArithOp::Sub)),
        "int8mul" => Some(PgProcOp::Int8Arith(ArithOp::Mul)),
        "int8div" => Some(PgProcOp::Int8Arith(ArithOp::Div)),
        "int8eq" => Some(PgProcOp::Int8Cmp(CmpOp::Eq)),
        "int8ne" => Some(PgProcOp::Int8Cmp(CmpOp::Ne)),
        "int8lt" => Some(PgProcOp::Int8Cmp(CmpOp::Lt)),
        "int8gt" => Some(PgProcOp::Int8Cmp(CmpOp::Gt)),
        "int8le" => Some(PgProcOp::Int8Cmp(CmpOp::Le)),
        "int8ge" => Some(PgProcOp::Int8Cmp(CmpOp::Ge)),
        "int4um" => Some(PgProcOp::Int4Neg),
        "int4pl" => Some(PgProcOp::Int4Arith(ArithOp::Add)),
        "int4mi" => Some(PgProcOp::Int4Arith(ArithOp::Sub)),
        "int4mul" => Some(PgProcOp::Int4Arith(ArithOp::Mul)),
        "int4div" => Some(PgProcOp::Int4Arith(ArithOp::Div)),
        "int4eq" => Some(PgProcOp::Int4Cmp(CmpOp::Eq)),
        "int4ne" => Some(PgProcOp::Int4Cmp(CmpOp::Ne)),
        "int4lt" => Some(PgProcOp::Int4Cmp(CmpOp::Lt)),
        "int4gt" => Some(PgProcOp::Int4Cmp(CmpOp::Gt)),
        "int4le" => Some(PgProcOp::Int4Cmp(CmpOp::Le)),
        "int4ge" => Some(PgProcOp::Int4Cmp(CmpOp::Ge)),
        "float8um" => Some(PgProcOp::Float8Neg),
        "float8pl" => Some(PgProcOp::Float8Arith(ArithOp::Add)),
        "float8mi" => Some(PgProcOp::Float8Arith(ArithOp::Sub)),
        "float8mul" => Some(PgProcOp::Float8Arith(ArithOp::Mul)),
        "float8div" => Some(PgProcOp::Float8Arith(ArithOp::Div)),
        "float8eq" => Some(PgProcOp::Float8Cmp(CmpOp::Eq)),
        "float8ne" => Some(PgProcOp::Float8Cmp(CmpOp::Ne)),
        "float8lt" => Some(PgProcOp::Float8Cmp(CmpOp::Lt)),
        "float8gt" => Some(PgProcOp::Float8Cmp(CmpOp::Gt)),
        "float8le" => Some(PgProcOp::Float8Cmp(CmpOp::Le)),
        "float8ge" => Some(PgProcOp::Float8Cmp(CmpOp::Ge)),
        _ => None,
    }
}

/// Resolves a PostgreSQL `pg_proc` OID from `amphora_pg_catalog` to its `copy_patch` stencil op.
pub fn pg_proc_op_by_oid(oid: u32) -> Option<PgProcOp> {
    let proc = amphora_pg_catalog::proc_by_oid(oid)?;
    classify_pg_proc_src(proc.src)
}

/// Live VDBE scan-loop lowering & streaming execution onto [`Executor`] (P2-9.1).
///
/// Recognizes single-table `Rewind .. Next` loops (filtered/unfiltered projections and
/// aggregates, covering SQLite VDBE opcodes and lowered PostgreSQL 19 `pg_proc_*` `int4`, `int8`,
/// and `float8` functions) in a single flat pass with zero runtime recursion, executes batches
/// through [`ScanSession`] with ski-rental promotion across batches and across repeated executions
/// of a prepared statement, and falls back seamlessly to VDBE on dynamic type mismatches or
/// unsupported shapes.
pub(crate) mod vdbe_loop {
    use super::{
        classify_pg_proc_src, eval_tier0_row, exact_i64_to_f64, truthy, AggState, AggValues,
        AggWhere, ArithOp, Batch, Cell, CmpOp, ColumnType, CompiledKernel, Dialect, Executor,
        KernelError, KernelPlan, Op, PgProcOp, ScanSession, Sum,
    };
    use crate::error::LimboError;
    use crate::function::{AccumulatorFunc, AggFunc, Func};
    use crate::numeric::Numeric;
    use crate::storage::btree::{CursorStep, CursorTrait};
    use crate::storage::pager::Pager;
    use crate::sync::Arc;
    use crate::translate::collate::CollationSeq;
    use crate::types::{AggContext, Cursor, IOCompletions, IOResult, Value};
    use crate::vdbe::affinity::Affinity;
    use crate::vdbe::builder::CursorType;
    use crate::vdbe::execute::{
        agg_step_fast, init_agg_payload, op_agg_step_slow, InsnFunctionStepResult, InsnResult,
    };
    use crate::vdbe::insn::{AggStepData, CmpInsFlags, Insn};
    use crate::vdbe::{BranchOffset, Program, ProgramState, Register, Row};
    use rustc_hash::{FxHashMap, FxHashSet};
    use std::collections::VecDeque;
    use std::num::NonZeroUsize;

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) enum InputSource {
        Column {
            column: usize,
            default: Option<Value>,
            real_affinity: bool,
        },
        RowId,
        InvariantReg(usize),
        Param(NonZeroUsize),
        ConstReal(f64),
    }

    #[derive(Debug, Clone)]
    pub(crate) struct CompiledStage {
        pub(crate) plan: KernelPlan,
        pub(crate) inputs: Vec<(InputSource, ColumnType)>,
        pub(crate) out_slots: Vec<usize>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum AggTargetKind {
        CountStar,
        /// `AggFunc::Count` whose argument is a loop-invariant register (how codegen emits
        /// `COUNT(*)` via `r[k] = 1`): counts every passing row iff `state.registers[reg]` is
        /// non-NULL at runtime, and 0 otherwise.
        CountInvariant(usize),
        Count,
        Sum,
        Min,
        Max,
    }

    #[derive(Debug, Clone, Copy)]
    pub(crate) struct AggTarget {
        pub(crate) agg_pc: usize,
        pub(crate) acc_reg: usize,
        pub(crate) kind: AggTargetKind,
    }

    #[derive(Debug, Clone)]
    pub(crate) enum ProjectOutput {
        Slot(usize),
        ConstNull,
        ConstInt(i64),
        ConstReal(f64),
    }

    #[derive(Debug, Clone)]
    pub(crate) enum LoopKind {
        FusedAgg {
            targets: Vec<AggTarget>,
        },
        ExprAgg {
            pred_out_idx: Option<usize>,
            steps: Vec<(usize, Option<usize>)>,
        },
        Project {
            result_start: usize,
            result_count: usize,
            pred_out_idx: Option<usize>,
            outputs: Vec<ProjectOutput>,
        },
    }

    #[derive(Debug, Clone)]
    pub(crate) struct VdbeJitLoop {
        pub(crate) cursor_id: usize,
        pub(crate) head_pc: usize,
        pub(crate) next_pc: usize,
        pub(crate) fullscan: bool,
        pub(crate) is_index: bool,
        pub(crate) dialect: Dialect,
        pub(crate) filter_stage: Option<CompiledStage>,
        pub(crate) eval_stage: CompiledStage,
        pub(crate) kind: LoopKind,
    }

    impl VdbeJitLoop {
        /// Exact VDBE instruction count of one compiled loop iteration (`head_pc..=next_pc`).
        #[inline]
        fn loop_insns(&self) -> u64 {
            let span = self.next_pc.saturating_sub(self.head_pc).saturating_add(1);
            u64::try_from(span).unwrap_or(u64::MAX).max(1)
        }
    }

    /// Cached per-loop analysis and ski-rental progression stored on [`ProgramState`].
    #[derive(Debug)]
    pub(crate) enum VdbeJitLoopState {
        Ineligible,
        Eligible {
            loop_plan: Box<VdbeJitLoop>,
            filter_interp_ns: u64,
            filter_kernel: Option<CompiledKernel>,
            eval_interp_ns: u64,
            eval_kernel: Option<CompiledKernel>,
        },
        /// Reusable batch/scratch/kernel cache for `leaf_batch::fused` keyed by `fused.next_pc`
        /// (strictly disjoint from `rewind_pc` keys).
        FusedLeaf(Box<crate::vdbe::leaf_batch::fused::FusedLeafCache>),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ScanPhase {
        ReadingCurrentRow,
        AdvancingNextRow,
        BailedAtCurrentCursor,
        Eof,
    }

    /// In-flight streaming execution state for a [`VdbeJitLoop`].
    #[derive(Debug)]
    pub(crate) struct ActiveVdbeJitScan {
        rewind_pc: usize,
        loop_plan: VdbeJitLoop,
        executor: Arc<Executor>,
        filter_interp_ns: u64,
        filter_kernel: Option<CompiledKernel>,
        eval_interp_ns: u64,
        eval_kernel: Option<CompiledKernel>,
        filter_batch: Option<Batch>,
        eval_batch: Batch,
        batch_rows: usize,
        fused_agg: AggState,
        filter_batches_run: usize,
        eval_batches_run: usize,
        phase: ScanPhase,
        ready_rows: VecDeque<Vec<Value>>,
        filter_scratch: Vec<EncodedCell>,
        eval_scratch: Vec<EncodedCell>,
        pending_error: Option<LimboError>,
        pending_io: Option<IOCompletions>,
    }

    /// Resolves a lowered `pg_proc_<oid>` function call to its stencil op (`int8*`, `int4*`, and
    /// `float8*`), gated on `amphora_pg_analysis::func::has_body` so live VDBE loops never diverge
    /// from scalar `dialect::postgres` execution.
    pub(crate) fn pg_int8_op(name: &str, arg_count: usize) -> Option<PgProcOp> {
        let rest = name.strip_prefix(amphora_pg_analysis::lower::PROC_FUNCTION)?;
        let oid_str = rest.split('_').next()?;
        let oid = oid_str.parse::<u32>().ok()?;
        let proc = amphora_pg_catalog::proc_by_oid(oid)?;
        if proc.args.len() != arg_count || !amphora_pg_analysis::func::has_body(proc) {
            return None;
        }
        classify_pg_proc_src(proc.src)
    }

    fn resolved_offset(offset: &BranchOffset) -> Option<usize> {
        match offset {
            BranchOffset::Offset(pc) => usize::try_from(*pc).ok(),
            BranchOffset::Label(_) | BranchOffset::Placeholder => None,
        }
    }

    fn invert_cmp(op: CmpOp) -> CmpOp {
        match op {
            CmpOp::Eq => CmpOp::Ne,
            CmpOp::Ne => CmpOp::Eq,
            CmpOp::Lt => CmpOp::Ge,
            CmpOp::Le => CmpOp::Gt,
            CmpOp::Gt => CmpOp::Le,
            CmpOp::Ge => CmpOp::Lt,
        }
    }

    struct CmpInsnParts<'a> {
        op: CmpOp,
        lhs: usize,
        rhs: usize,
        target_pc: &'a BranchOffset,
        flags: CmpInsFlags,
        collation: Option<CollationSeq>,
    }

    fn cmp_insn_parts(insn: &Insn) -> Option<CmpInsnParts<'_>> {
        let (op, lhs, rhs, target_pc, flags, collation) = match insn {
            Insn::Eq {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Eq, *lhs, *rhs, target_pc, *flags, *collation),
            Insn::Ne {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Ne, *lhs, *rhs, target_pc, *flags, *collation),
            Insn::Lt {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Lt, *lhs, *rhs, target_pc, *flags, *collation),
            Insn::Le {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Le, *lhs, *rhs, target_pc, *flags, *collation),
            Insn::Gt {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Gt, *lhs, *rhs, target_pc, *flags, *collation),
            Insn::Ge {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            } => (CmpOp::Ge, *lhs, *rhs, target_pc, *flags, *collation),
            _ => return None,
        };
        Some(CmpInsnParts {
            op,
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        })
    }

    fn cmp_flags_supported(flags: CmpInsFlags, collation: Option<CollationSeq>) -> bool {
        if flags.has_nulleq() || flags.has_array_cmp() {
            return false;
        }
        if !matches!(
            collation,
            None | Some(CollationSeq::Binary | CollationSeq::Unset)
        ) {
            return false;
        }
        // Only TEXT affinity coerces numeric operands to strings (`"10" < "2"`); BLOB/NONE (0x00)
        // and numeric affinities compare two integers or two floats identically to IntCmp/RealCmp.
        !matches!(flags.get_affinity(), Affinity::Text)
    }

    #[derive(Debug, Clone)]
    enum SymVal {
        Input(usize, ColumnType),
        Op(usize, ColumnType),
        ConstInt(i64),
        ConstReal(f64),
        ConstNull,
        InvariantReg(usize),
        Param(NonZeroUsize),
        Invalidated,
    }

    #[derive(Debug, Clone, Copy)]
    enum RefSlot {
        Input(usize),
        Op(usize),
    }

    #[derive(Debug, Clone, Copy)]
    enum RawOp {
        Imm(i64),
        IntArith(ArithOp, RefSlot, RefSlot),
        Int4Arith(ArithOp, RefSlot, RefSlot),
        RealArith(ArithOp, RefSlot, RefSlot),
        IntCmp(CmpOp, RefSlot, RefSlot),
        Int4Cmp(CmpOp, RefSlot, RefSlot),
        RealCmp(CmpOp, RefSlot, RefSlot),
        Neg(RefSlot),
        Int4Neg(RefSlot),
        RealNeg(RefSlot),
        And(RefSlot, RefSlot),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum PredNode {
        True,
        False,
        Atom(usize), // index into StageBuilder::ops (Int slot)
        And(usize, usize),
        Or(usize, usize),
    }

    #[derive(Debug, Clone, Copy)]
    enum BranchCond {
        Goto {
            target: usize,
        },
        Cond {
            target: usize,
            jump_if_null: bool,
            /// Truthy when the jump's condition holds.
            when_jump: RefSlot,
            /// Truthy when the jump's condition does NOT hold (non-null).
            when_fall: RefSlot,
        },
    }

    struct StageBuilder {
        inputs: Vec<(InputSource, ColumnType)>,
        ops: Vec<RawOp>,
        op_types: Vec<ColumnType>,
        has_faulting_pg_op: bool,
    }

    impl StageBuilder {
        fn new() -> Self {
            Self {
                inputs: Vec::new(),
                ops: Vec::new(),
                op_types: Vec::new(),
                has_faulting_pg_op: false,
            }
        }

        fn add_input(&mut self, source: InputSource, ty: ColumnType) -> usize {
            for (idx, (existing, existing_ty)) in self.inputs.iter().enumerate() {
                if *existing_ty == ty && existing == &source {
                    return idx;
                }
            }
            let idx = self.inputs.len();
            self.inputs.push((source, ty));
            idx
        }

        fn emit(&mut self, op: RawOp, ty: ColumnType) -> RefSlot {
            let idx = self.ops.len();
            self.ops.push(op);
            self.op_types.push(ty);
            RefSlot::Op(idx)
        }

        fn emit_imm(&mut self, v: i64) -> RefSlot {
            self.emit(RawOp::Imm(v), ColumnType::Int)
        }

        fn emit_not(&mut self, a: RefSlot) -> RefSlot {
            let zero = self.emit_imm(0);
            self.emit(RawOp::IntCmp(CmpOp::Eq, a, zero), ColumnType::Int)
        }

        fn emit_or(&mut self, a: RefSlot, b: RefSlot) -> RefSlot {
            let zero = self.emit_imm(0);
            let not_a = self.emit(RawOp::IntCmp(CmpOp::Eq, a, zero), ColumnType::Int);
            let not_b = self.emit(RawOp::IntCmp(CmpOp::Eq, b, zero), ColumnType::Int);
            let both_false = self.emit(RawOp::And(not_a, not_b), ColumnType::Int);
            self.emit(RawOp::IntCmp(CmpOp::Eq, both_false, zero), ColumnType::Int)
        }

        fn materialize_int(&mut self, val: &SymVal) -> Option<RefSlot> {
            match val {
                SymVal::Input(idx, ColumnType::Int) => Some(RefSlot::Input(*idx)),
                SymVal::Op(idx, ColumnType::Int) => Some(RefSlot::Op(*idx)),
                SymVal::ConstInt(v) => Some(self.emit_imm(*v)),
                SymVal::InvariantReg(r) => {
                    let idx = self.add_input(InputSource::InvariantReg(*r), ColumnType::Int);
                    Some(RefSlot::Input(idx))
                }
                SymVal::Param(p) => {
                    let idx = self.add_input(InputSource::Param(*p), ColumnType::Int);
                    Some(RefSlot::Input(idx))
                }
                _ => None,
            }
        }

        fn materialize_real(&mut self, val: &SymVal) -> Option<RefSlot> {
            match val {
                SymVal::Input(idx, ColumnType::Real) => Some(RefSlot::Input(*idx)),
                SymVal::Op(idx, ColumnType::Real) => Some(RefSlot::Op(*idx)),
                SymVal::ConstReal(v) => {
                    let idx = self.add_input(InputSource::ConstReal(*v), ColumnType::Real);
                    Some(RefSlot::Input(idx))
                }
                SymVal::ConstInt(v) => {
                    let f = exact_i64_to_f64(*v)?;
                    let idx = self.add_input(InputSource::ConstReal(f), ColumnType::Real);
                    Some(RefSlot::Input(idx))
                }
                SymVal::InvariantReg(r) => {
                    let idx = self.add_input(InputSource::InvariantReg(*r), ColumnType::Real);
                    Some(RefSlot::Input(idx))
                }
                SymVal::Param(p) => {
                    let idx = self.add_input(InputSource::Param(*p), ColumnType::Real);
                    Some(RefSlot::Input(idx))
                }
                _ => None,
            }
        }

        fn pair_type(a: &SymVal, b: &SymVal) -> Option<ColumnType> {
            let known = |v: &SymVal| match v {
                SymVal::Input(_, ty) | SymVal::Op(_, ty) => Some(*ty),
                SymVal::ConstReal(_) => Some(ColumnType::Real),
                SymVal::ConstInt(_) => Some(ColumnType::Int),
                SymVal::InvariantReg(_) | SymVal::Param(_) => None,
                SymVal::ConstNull | SymVal::Invalidated => None,
            };
            if matches!(a, SymVal::Invalidated | SymVal::ConstNull)
                || matches!(b, SymVal::Invalidated | SymVal::ConstNull)
            {
                return None;
            }
            match (known(a), known(b)) {
                (Some(ColumnType::Real), Some(ColumnType::Real)) => Some(ColumnType::Real),
                (Some(ColumnType::Real), Some(ColumnType::Int)) if matches!(b, SymVal::ConstInt(v) if exact_i64_to_f64(*v).is_some()) => {
                    Some(ColumnType::Real)
                }
                (Some(ColumnType::Int), Some(ColumnType::Real)) if matches!(a, SymVal::ConstInt(v) if exact_i64_to_f64(*v).is_some()) => {
                    Some(ColumnType::Real)
                }
                (Some(ColumnType::Real), None) | (None, Some(ColumnType::Real)) => {
                    Some(ColumnType::Real)
                }
                (Some(ColumnType::Int), Some(ColumnType::Int))
                | (Some(ColumnType::Int), None)
                | (None, Some(ColumnType::Int)) => Some(ColumnType::Int),
                _ => None,
            }
        }

        fn resolve_slot(&self, slot: RefSlot) -> Option<u16> {
            let raw = match slot {
                RefSlot::Input(idx) => idx,
                RefSlot::Op(idx) => self.inputs.len().checked_add(idx)?,
            };
            u16::try_from(raw).ok()
        }

        fn build(
            self,
            agg: Option<(RefSlot, RefSlot)>,
            out_refs: &[RefSlot],
        ) -> Option<CompiledStage> {
            let input_types: Vec<ColumnType> = self.inputs.iter().map(|(_, ty)| *ty).collect();
            let mut ops = Vec::new();
            ops.try_reserve_exact(self.ops.len()).ok()?;
            for raw in &self.ops {
                let op = match *raw {
                    RawOp::Imm(v) => Op::Imm(v),
                    RawOp::IntArith(op, a, b) => {
                        Op::IntArith(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::Int4Arith(op, a, b) => {
                        Op::Int4Arith(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::RealArith(op, a, b) => {
                        Op::RealArith(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::IntCmp(op, a, b) => {
                        Op::IntCmp(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::Int4Cmp(op, a, b) => {
                        Op::Int4Cmp(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::RealCmp(op, a, b) => {
                        Op::RealCmp(op, self.resolve_slot(a)?, self.resolve_slot(b)?)
                    }
                    RawOp::Neg(a) => Op::Neg(self.resolve_slot(a)?),
                    RawOp::Int4Neg(a) => Op::Int4Neg(self.resolve_slot(a)?),
                    RawOp::RealNeg(a) => Op::RealNeg(self.resolve_slot(a)?),
                    RawOp::And(a, b) => Op::And(self.resolve_slot(a)?, self.resolve_slot(b)?),
                };
                ops.push(op);
            }
            let agg_where = match agg {
                Some((pred, val)) => Some(AggWhere {
                    pred: self.resolve_slot(pred)?,
                    val: self.resolve_slot(val)?,
                }),
                None => None,
            };
            let mut out_slots = Vec::new();
            out_slots.try_reserve_exact(out_refs.len()).ok()?;
            for &r in out_refs {
                out_slots.push(usize::from(self.resolve_slot(r)?));
            }
            let plan = KernelPlan::new(&input_types, ops, agg_where).ok()?;
            Some(CompiledStage {
                plan,
                inputs: self.inputs,
                out_slots,
            })
        }
    }

    fn is_zero_or_null_cmp(
        insns: &[(Insn, usize)],
        pc: usize,
        end: usize,
    ) -> Option<(usize, CmpOp, usize, usize)> {
        let Some((Insn::Integer { value: 1, dest }, _)) = insns.get(pc) else {
            return None;
        };
        let pc1 = pc.checked_add(1)?;
        let pc2 = pc.checked_add(2)?;
        let pc3 = pc.checked_add(3)?;
        if pc3 > end {
            return None;
        }
        let parts = cmp_insn_parts(&insns.get(pc1)?.0)?;
        if resolved_offset(parts.target_pc) != Some(pc3)
            || parts.flags.has_jump_if_null()
            || !cmp_flags_supported(parts.flags, parts.collation)
        {
            return None;
        }
        match &insns.get(pc2)?.0 {
            Insn::ZeroOrNull {
                rg1,
                rg2,
                dest: zdest,
            } if *zdest == *dest && *rg1 == parts.lhs && *rg2 == parts.rhs => {
                Some((*dest, parts.op, parts.lhs, parts.rhs))
            }
            _ => None,
        }
    }

    fn check_post_loop_exit(insns: &[(Insn, usize)], after_next: usize, is_agg: bool) -> bool {
        let mut pc = after_next;
        let limit = insns.len();
        let mut steps = 0usize;
        while pc < limit && steps < limit {
            steps = steps.saturating_add(1);
            let Some((insn, _)) = insns.get(pc) else {
                return false;
            };
            match insn {
                Insn::Halt { .. } => return true,
                Insn::Close { .. } | Insn::Noop | Insn::CountRows { .. } => {
                    pc = pc.saturating_add(1);
                }
                Insn::Goto { target_pc } => {
                    let Some(t) = resolved_offset(target_pc) else {
                        return false;
                    };
                    pc = t;
                }
                Insn::AggFinal { .. }
                | Insn::AggValue { .. }
                | Insn::Copy { .. }
                | Insn::ResultRow { .. }
                    if is_agg =>
                {
                    pc = pc.saturating_add(1);
                }
                _ => return false,
            }
        }
        false
    }

    /// Lowers a single-table `Rewind .. Next` scan loop into a [`VdbeJitLoop`], returning `None`
    /// whenever any instruction, collation, affinity, or control-flow shape is ineligible.
    pub(crate) fn analyze_rewind_loop(program: &Program, rewind_pc: usize) -> Option<VdbeJitLoop> {
        analyze_rewind_loop_inner(program, rewind_pc, false)
    }

    /// Lowers a single-table `Rewind .. Next` scan loop for `leaf_batch::fused`, additionally
    /// allowing aggregate loops with zero arithmetic ops (e.g. `SELECT SUM(x), MIN(x), MAX(x)`
    /// over REAL or multi-column INT scans) so they execute via 4-wide SIMD batch aggregators.
    pub(crate) fn analyze_fused_leaf_loop(
        program: &Program,
        rewind_pc: usize,
    ) -> Option<VdbeJitLoop> {
        analyze_rewind_loop_inner(program, rewind_pc, true)
    }

    struct TailSplitAnalysis {
        /// Registers read in `body_pc..next_pc` before any write in `body_pc..next_pc`.
        live_in_regs: FxHashSet<usize>,
        /// True when `body_pc..next_pc` loads at least one table column or rowid not already
        /// present in `filter_inputs` (so late materialization avoids decoding those columns for
        /// filtered-out rows).
        has_extra_column: bool,
        /// True when `body_pc..next_pc` reads a register carrying a computed filter `SymVal::Op`.
        reads_filter_op: bool,
    }

    fn analyze_tail_for_split(
        insns: &[(Insn, usize)],
        body_pc: usize,
        next_pc: usize,
        cursor_id: usize,
        filter_inputs: &[(InputSource, ColumnType)],
        filter_reg_state: &FxHashMap<usize, SymVal>,
    ) -> Option<TailSplitAnalysis> {
        let mut live_in_regs = FxHashSet::default();
        let mut written = FxHashSet::default();
        let mut has_extra_column = false;
        let mut reads_filter_op = false;

        let filter_has_col = |col: usize| {
            filter_inputs
                .iter()
                .any(|(src, _)| matches!(src, InputSource::Column { column, .. } if *column == col))
        };
        let filter_has_rowid = filter_inputs
            .iter()
            .any(|(src, _)| matches!(src, InputSource::RowId));

        let mut note_read = |reg: usize, written: &FxHashSet<usize>| {
            if !written.contains(&reg) {
                live_in_regs.insert(reg);
                if matches!(filter_reg_state.get(&reg), Some(SymVal::Op(_, _))) {
                    reads_filter_op = true;
                }
            }
        };

        let mut pc = body_pc;
        while pc < next_pc {
            if let Some((dest, _, lhs, rhs)) = is_zero_or_null_cmp(insns, pc, next_pc) {
                note_read(lhs, &written);
                note_read(rhs, &written);
                written.insert(dest);
                pc = pc.checked_add(3)?;
                continue;
            }
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {}
                Insn::Column {
                    cursor_id: c,
                    column,
                    dest,
                    ..
                } => {
                    if *c == cursor_id && !filter_has_col(*column) {
                        has_extra_column = true;
                    }
                    written.insert(*dest);
                }
                Insn::ColumnRange {
                    cursor_id: c,
                    start_column,
                    dest,
                    defaults,
                } => {
                    for offset in 0..defaults.len() {
                        let col = start_column.checked_add(offset)?;
                        if *c == cursor_id && !filter_has_col(col) {
                            has_extra_column = true;
                        }
                        written.insert(dest.checked_add(offset)?);
                    }
                }
                Insn::RowId { cursor_id: c, dest } => {
                    if *c == cursor_id && !filter_has_rowid {
                        has_extra_column = true;
                    }
                    written.insert(*dest);
                }
                Insn::RealAffinity { register } => {
                    note_read(*register, &written);
                    written.insert(*register);
                }
                Insn::Integer { dest, .. }
                | Insn::Real { dest, .. }
                | Insn::Variable { dest, .. } => {
                    written.insert(*dest);
                }
                Insn::Null { dest, dest_end } => {
                    let end_reg = dest_end.unwrap_or(*dest);
                    for reg in *dest..=end_reg {
                        written.insert(reg);
                    }
                }
                Insn::Copy {
                    src_reg,
                    dst_reg,
                    extra_amount,
                } => {
                    for k in 0..=*extra_amount {
                        note_read(src_reg.checked_add(k)?, &written);
                        written.insert(dst_reg.checked_add(k)?);
                    }
                }
                Insn::Move {
                    source_reg,
                    dest_reg,
                    count,
                } => {
                    for k in 0..*count {
                        let s = source_reg.checked_add(k)?;
                        note_read(s, &written);
                        written.insert(dest_reg.checked_add(k)?);
                        written.insert(s);
                    }
                }
                Insn::Add { lhs, rhs, dest }
                | Insn::Subtract { lhs, rhs, dest }
                | Insn::Multiply { lhs, rhs, dest }
                | Insn::Divide { lhs, rhs, dest }
                | Insn::And { lhs, rhs, dest }
                | Insn::Or { lhs, rhs, dest } => {
                    note_read(*lhs, &written);
                    note_read(*rhs, &written);
                    written.insert(*dest);
                }
                Insn::Not { reg, dest } => {
                    note_read(*reg, &written);
                    written.insert(*dest);
                }
                Insn::Function {
                    start_reg,
                    dest,
                    func,
                    ..
                } => {
                    for k in 0..func.arg_count {
                        note_read(start_reg.checked_add(k)?, &written);
                    }
                    written.insert(*dest);
                }
                Insn::AggStep { data } => {
                    if !matches!(data.func, AccumulatorFunc::Agg(AggFunc::Count0)) {
                        note_read(data.col, &written);
                    }
                }
                Insn::ResultRow { start_reg, count } => {
                    for k in 0..*count {
                        note_read(start_reg.checked_add(k)?, &written);
                    }
                }
                _ => return None,
            }
            pc = pc.checked_add(1)?;
        }

        Some(TailSplitAnalysis {
            live_in_regs,
            has_extra_column,
            reads_filter_op,
        })
    }

    fn analyze_rewind_loop_inner(
        program: &Program,
        rewind_pc: usize,
        allow_empty_agg_ops: bool,
    ) -> Option<VdbeJitLoop> {
        if program.is_subprogram {
            return None;
        }
        let insns = program.insns.as_slice();
        let (cursor_id, empty_pc) = match &insns.get(rewind_pc)?.0 {
            Insn::Rewind {
                cursor_id,
                pc_if_empty,
            } => (*cursor_id, resolved_offset(pc_if_empty)?),
            _ => return None,
        };
        let table = match program.cursor_ref.get(cursor_id) {
            Some((_, CursorType::BTreeTable(table))) => table,
            _ => return None,
        };
        let head = rewind_pc.checked_add(1)?;
        if empty_pc <= head {
            return None;
        }
        let next_pc = empty_pc.checked_sub(1)?;
        let (fullscan, is_index) = match &insns.get(next_pc)?.0 {
            Insn::Next {
                cursor_id: ncid,
                pc_if_next,
                fullscan,
                is_index,
            } if *ncid == cursor_id && resolved_offset(pc_if_next) == Some(head) => {
                (*fullscan, *is_index)
            }
            _ => return None,
        };

        // Ensure no jump outside `head..next_pc` lands inside `head + 1 ..= next_pc`.
        for (pc, (insn, _)) in insns.iter().enumerate() {
            if pc >= head && pc <= next_pc {
                continue;
            }
            if let Some(target) = jump_target_of(insn) {
                if target > head && target <= next_pc {
                    return None;
                }
            }
        }

        // First scan: classify dialect, verify forward-only jumps, find `body_pc` and tail kind.
        let is_pg_db = program.connection.dialect().name() == "postgres";
        let mut saw_pg_proc = false;
        let mut saw_sqlite_arith = false;
        let mut last_branch_pc: Option<usize> = None;
        let mut max_branch_target: usize = head;
        let mut agg_pcs: Vec<usize> = Vec::new();
        let mut result_row: Option<(usize, usize, usize)> = None;
        let mut jump_to_min_src: FxHashMap<usize, usize> = FxHashMap::default();
        let mut pc = head;
        while pc < next_pc {
            if is_zero_or_null_cmp(insns, pc, next_pc).is_some() {
                pc = pc.checked_add(3)?;
                continue;
            }
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop
                | Insn::Column { .. }
                | Insn::ColumnRange { .. }
                | Insn::RealAffinity { .. }
                | Insn::RowId { .. }
                | Insn::Integer { .. }
                | Insn::Real { .. }
                | Insn::Null { .. }
                | Insn::Variable { .. }
                | Insn::Copy { .. }
                | Insn::Move { .. }
                | Insn::And { .. }
                | Insn::Or { .. }
                | Insn::Not { .. } => {}
                Insn::Add { .. }
                | Insn::Subtract { .. }
                | Insn::Multiply { .. }
                | Insn::Divide { .. } => {
                    saw_sqlite_arith = true;
                }
                Insn::Function { func, .. } => match &func.func {
                    Func::Dialect(name)
                        if is_pg_db && pg_int8_op(name, func.arg_count).is_some() =>
                    {
                        saw_pg_proc = true;
                    }
                    _ => return None,
                },
                Insn::AggStep { .. } => {
                    agg_pcs.push(pc);
                }
                Insn::ResultRow { start_reg, count } => {
                    if result_row.is_some() || pc.checked_add(1)? != next_pc {
                        return None;
                    }
                    result_row = Some((pc, *start_reg, *count));
                }
                Insn::Eq {
                    target_pc,
                    flags,
                    collation,
                    ..
                }
                | Insn::Ne {
                    target_pc,
                    flags,
                    collation,
                    ..
                }
                | Insn::Lt {
                    target_pc,
                    flags,
                    collation,
                    ..
                }
                | Insn::Le {
                    target_pc,
                    flags,
                    collation,
                    ..
                }
                | Insn::Gt {
                    target_pc,
                    flags,
                    collation,
                    ..
                }
                | Insn::Ge {
                    target_pc,
                    flags,
                    collation,
                    ..
                } => {
                    if !cmp_flags_supported(*flags, *collation) {
                        return None;
                    }
                    let t = resolved_offset(target_pc)?;
                    if t <= pc || t > next_pc {
                        return None;
                    }
                    last_branch_pc = Some(pc);
                    if t < next_pc {
                        max_branch_target = max_branch_target.max(t);
                        jump_to_min_src
                            .entry(t)
                            .and_modify(|m| *m = (*m).min(pc))
                            .or_insert(pc);
                    }
                }
                Insn::If { target_pc, .. }
                | Insn::IfNot { target_pc, .. }
                | Insn::IsNull { target_pc, .. }
                | Insn::NotNull { target_pc, .. }
                | Insn::Goto { target_pc } => {
                    let t = resolved_offset(target_pc)?;
                    if t <= pc || t > next_pc {
                        return None;
                    }
                    last_branch_pc = Some(pc);
                    if t < next_pc {
                        max_branch_target = max_branch_target.max(t);
                        jump_to_min_src
                            .entry(t)
                            .and_modify(|m| *m = (*m).min(pc))
                            .or_insert(pc);
                    }
                }
                _ => return None,
            }
            pc = pc.checked_add(1)?;
        }

        if saw_pg_proc && saw_sqlite_arith {
            return None;
        }
        let dialect = if saw_pg_proc {
            Dialect::Postgres
        } else {
            Dialect::Sqlite
        };
        let is_agg = !agg_pcs.is_empty();
        if is_agg && result_row.is_some() {
            return None;
        }
        if !is_agg && result_row.is_none() {
            return None;
        }
        if !check_post_loop_exit(insns, empty_pc, is_agg) {
            return None;
        }

        let body_pc = match last_branch_pc {
            Some(last) => max_branch_target.max(last.checked_add(1)?),
            None => head,
        };
        if body_pc > next_pc {
            return None;
        }
        for &agg_pc in &agg_pcs {
            if agg_pc < body_pc {
                return None;
            }
        }
        if let Some((rr_pc, _, _)) = result_row {
            if rr_pc < body_pc {
                return None;
            }
        }

        // Symbolic lowering of filter region `head..body_pc` and tail `body_pc..next_pc`.
        let has_filter = body_pc > head;

        let mut filter_reg_state: FxHashMap<usize, SymVal> = FxHashMap::default();
        let mut filter_written_at: FxHashMap<usize, usize> = FxHashMap::default();
        let mut filter_builder = StageBuilder::new();
        let mut branches: FxHashMap<usize, BranchCond> = FxHashMap::default();

        if has_filter {
            let filter_ctx = LowerCtx {
                insns,
                end: body_pc,
                cursor_id,
                table,
                dialect,
            };
            let mut saw_branch = false;
            let mut pc = head;
            while pc < body_pc {
                if let Some(&min_src) = jump_to_min_src.get(&pc) {
                    for (&reg, &wpc) in &filter_written_at {
                        if wpc > min_src {
                            filter_reg_state.insert(reg, SymVal::Invalidated);
                        }
                    }
                }
                if let Some((dest, op, lhs, rhs)) = is_zero_or_null_cmp(insns, pc, body_pc) {
                    let sym = lower_cmp_val(&mut filter_builder, &filter_reg_state, op, lhs, rhs)?;
                    filter_reg_state.insert(dest, sym);
                    filter_written_at.insert(dest, pc);
                    pc = pc.checked_add(3)?;
                    continue;
                }
                let (insn, _) = insns.get(pc)?;
                if let Some(cond) = lower_branch_insn(insn, &mut filter_builder, &filter_reg_state)?
                {
                    branches.insert(pc, cond);
                    saw_branch = true;
                    pc = pc.checked_add(1)?;
                    continue;
                }
                let prev_fault = filter_builder.has_faulting_pg_op;
                let step = lower_expr_insn(
                    &filter_ctx,
                    pc,
                    &mut filter_builder,
                    &mut filter_reg_state,
                    &mut filter_written_at,
                )?;
                if dialect == Dialect::Postgres
                    && saw_branch
                    && !prev_fault
                    && filter_builder.has_faulting_pg_op
                {
                    // Guarded faulting PG arithmetic inside WHERE requires exact short-circuiting.
                    return None;
                }
                pc = pc.checked_add(step)?;
            }
        }

        let pred_ref_in_filter = if has_filter {
            let pred =
                build_filter_predicate(head, body_pc, next_pc, &branches, &mut filter_builder)?;
            Some(pred)
        } else {
            None
        };

        // Invalidate any register written after a branch jumping to `body_pc` before lowering tail.
        if let Some(&min_src) = jump_to_min_src.get(&body_pc) {
            for (&reg, &wpc) in &filter_written_at {
                if wpc > min_src {
                    filter_reg_state.insert(reg, SymVal::Invalidated);
                }
            }
        }

        // Now lower the unconditional tail `body_pc..next_pc`. Split `filter_stage` from
        // `eval_stage` in PostgreSQL (short-circuit safety) and for fused leaf-batch aggregates
        // whose tail materializes payload columns not read in `WHERE` (predicate-first late
        // materialization).
        let tail_split = if has_filter {
            analyze_tail_for_split(
                insns,
                body_pc,
                next_pc,
                cursor_id,
                &filter_builder.inputs,
                &filter_reg_state,
            )
        } else {
            None
        };
        let split_filter = has_filter
            && (dialect == Dialect::Postgres
                || (allow_empty_agg_ops
                    && is_agg
                    && tail_split
                        .as_ref()
                        .is_some_and(|t| t.has_extra_column && !t.reads_filter_op)));

        let (filter_stage, mut eval_builder, mut eval_reg_state, mut eval_written_at, fused_pred) =
            if split_filter {
                let pred = pred_ref_in_filter?;
                let f_stage = filter_builder.build(None, &[pred])?;
                let mut e_builder = StageBuilder::new();
                let mut e_regs: FxHashMap<usize, SymVal> = FxHashMap::default();
                for (&reg, sym) in &filter_reg_state {
                    match sym {
                        SymVal::Input(idx, ty) => {
                            if tail_split
                                .as_ref()
                                .is_none_or(|t| t.live_in_regs.contains(&reg))
                            {
                                let (src, _) = f_stage.inputs.get(*idx)?;
                                let new_idx = e_builder.add_input(src.clone(), *ty);
                                e_regs.insert(reg, SymVal::Input(new_idx, *ty));
                            } else {
                                e_regs.insert(reg, SymVal::Invalidated);
                            }
                        }
                        SymVal::ConstInt(v) => {
                            e_regs.insert(reg, SymVal::ConstInt(*v));
                        }
                        SymVal::ConstReal(v) => {
                            e_regs.insert(reg, SymVal::ConstReal(*v));
                        }
                        SymVal::ConstNull => {
                            e_regs.insert(reg, SymVal::ConstNull);
                        }
                        SymVal::InvariantReg(r) => {
                            e_regs.insert(reg, SymVal::InvariantReg(*r));
                        }
                        SymVal::Param(p) => {
                            e_regs.insert(reg, SymVal::Param(*p));
                        }
                        SymVal::Op(_, _) | SymVal::Invalidated => {
                            e_regs.insert(reg, SymVal::Invalidated);
                        }
                    }
                }
                (Some(f_stage), e_builder, e_regs, FxHashMap::default(), None)
            } else {
                (
                    None,
                    filter_builder,
                    filter_reg_state,
                    filter_written_at,
                    pred_ref_in_filter,
                )
            };

        let eval_ctx = LowerCtx {
            insns,
            end: next_pc,
            cursor_id,
            table,
            dialect,
        };
        let mut agg_step_refs: Vec<(usize, &crate::vdbe::insn::AggStepData, Option<SymVal>)> =
            Vec::new();
        let mut pc = body_pc;
        while pc < next_pc {
            if let Some((dest, op, lhs, rhs)) = is_zero_or_null_cmp(insns, pc, next_pc) {
                let sym = lower_cmp_val(&mut eval_builder, &eval_reg_state, op, lhs, rhs)?;
                eval_reg_state.insert(dest, sym);
                eval_written_at.insert(dest, pc);
                pc = pc.checked_add(3)?;
                continue;
            }
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::ResultRow { .. } => {
                    pc = pc.checked_add(1)?;
                }
                Insn::AggStep { data } => {
                    let arg = match &data.func {
                        AccumulatorFunc::Agg(AggFunc::Count0) => None,
                        AccumulatorFunc::Agg(
                            AggFunc::Count
                            | AggFunc::Sum
                            | AggFunc::Total
                            | AggFunc::Avg
                            | AggFunc::Min
                            | AggFunc::Max,
                        ) => {
                            if data.comparator.is_some()
                                || !matches!(
                                    data.collation,
                                    None | Some(CollationSeq::Binary | CollationSeq::Unset)
                                )
                            {
                                return None;
                            }
                            Some(resolve_reg(&eval_reg_state, data.col)?)
                        }
                        _ => return None,
                    };
                    agg_step_refs.push((pc, data, arg));
                    pc = pc.checked_add(1)?;
                }
                _ => {
                    let step = lower_expr_insn(
                        &eval_ctx,
                        pc,
                        &mut eval_builder,
                        &mut eval_reg_state,
                        &mut eval_written_at,
                    )?;
                    pc = pc.checked_add(step)?;
                }
            }
        }

        // Build final KernelPlan(s) and LoopKind.
        if let Some((_, result_start, result_count)) = result_row {
            let mut out_refs: Vec<RefSlot> = Vec::new();
            let pred_out_idx = match fused_pred {
                Some(pred) => {
                    let idx = out_refs.len();
                    out_refs.push(pred);
                    Some(idx)
                }
                None => None,
            };
            let mut outputs = Vec::new();
            outputs.try_reserve_exact(result_count).ok()?;
            for offset in 0..result_count {
                let reg = result_start.checked_add(offset)?;
                let sym = resolve_reg(&eval_reg_state, reg)?;
                let item = match sym {
                    SymVal::Input(idx, _) => {
                        let out_idx = out_refs.len();
                        out_refs.push(RefSlot::Input(idx));
                        ProjectOutput::Slot(out_idx)
                    }
                    SymVal::Op(idx, _) => {
                        let out_idx = out_refs.len();
                        out_refs.push(RefSlot::Op(idx));
                        ProjectOutput::Slot(out_idx)
                    }
                    SymVal::ConstInt(v) => ProjectOutput::ConstInt(v),
                    SymVal::ConstReal(v) => ProjectOutput::ConstReal(v),
                    SymVal::ConstNull => ProjectOutput::ConstNull,
                    SymVal::InvariantReg(_) | SymVal::Param(_) | SymVal::Invalidated => {
                        return None;
                    }
                };
                outputs.push(item);
            }
            if eval_builder.ops.is_empty() && filter_stage.is_none() {
                return None;
            }
            let eval_stage = eval_builder.build(None, &out_refs)?;
            return Some(VdbeJitLoop {
                cursor_id,
                head_pc: head,
                next_pc,
                fullscan,
                is_index,
                dialect,
                filter_stage,
                eval_stage,
                kind: LoopKind::Project {
                    result_start,
                    result_count,
                    pred_out_idx,
                    outputs,
                },
            });
        }

        // Aggregate loop: check whether fused `AggWhere` applies (single integer value slot,
        // Sqlite dialect, only Count0/Count/Sum/Min/Max).
        let can_fuse_agg = filter_stage.is_none() && dialect == Dialect::Sqlite && {
            let mut common_val: Option<RefSlot> = None;
            let mut ok = !agg_step_refs.is_empty();
            for (_, data, arg) in &agg_step_refs {
                match (&data.func, arg) {
                    (AccumulatorFunc::Agg(AggFunc::Count0), None)
                    | (AccumulatorFunc::Agg(AggFunc::Count), Some(SymVal::InvariantReg(_))) => {}
                    (
                        AccumulatorFunc::Agg(
                            AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max,
                        ),
                        Some(SymVal::Input(idx, ColumnType::Int)),
                    ) => {
                        let r = RefSlot::Input(*idx);
                        match common_val {
                            None => common_val = Some(r),
                            Some(RefSlot::Input(prev)) if prev == *idx => {}
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    (
                        AccumulatorFunc::Agg(
                            AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max,
                        ),
                        Some(SymVal::Op(idx, ColumnType::Int)),
                    ) => {
                        let r = RefSlot::Op(*idx);
                        match common_val {
                            None => common_val = Some(r),
                            Some(RefSlot::Op(prev)) if prev == *idx => {}
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
            ok
        };

        if can_fuse_agg {
            let pred_slot = match fused_pred {
                Some(p) => p,
                None => eval_builder.emit_imm(1),
            };
            let mut val_slot: Option<RefSlot> = None;
            let mut targets = Vec::new();
            targets.try_reserve_exact(agg_step_refs.len()).ok()?;
            for &(agg_pc, data, ref arg) in &agg_step_refs {
                let kind = match (&data.func, arg) {
                    (AccumulatorFunc::Agg(AggFunc::Count0), None) => AggTargetKind::CountStar,
                    (AccumulatorFunc::Agg(AggFunc::Count), Some(SymVal::InvariantReg(reg))) => {
                        AggTargetKind::CountInvariant(*reg)
                    }
                    (AccumulatorFunc::Agg(AggFunc::Count), _) => AggTargetKind::Count,
                    (AccumulatorFunc::Agg(AggFunc::Sum), _) => AggTargetKind::Sum,
                    (AccumulatorFunc::Agg(AggFunc::Min), _) => AggTargetKind::Min,
                    (AccumulatorFunc::Agg(AggFunc::Max), _) => AggTargetKind::Max,
                    _ => return None,
                };
                if let Some(sym) = arg {
                    match sym {
                        SymVal::InvariantReg(_) => {}
                        SymVal::Input(idx, ColumnType::Int) => {
                            val_slot = Some(RefSlot::Input(*idx));
                        }
                        SymVal::Op(idx, ColumnType::Int) => {
                            val_slot = Some(RefSlot::Op(*idx));
                        }
                        _ => return None,
                    }
                }
                targets.push(AggTarget {
                    agg_pc,
                    acc_reg: data.acc_reg,
                    kind,
                });
            }
            let val_slot = val_slot.unwrap_or(pred_slot);
            let eval_stage = eval_builder.build(Some((pred_slot, val_slot)), &[])?;
            return Some(VdbeJitLoop {
                cursor_id,
                head_pc: head,
                next_pc,
                fullscan,
                is_index,
                dialect,
                filter_stage: None,
                eval_stage,
                kind: LoopKind::FusedAgg { targets },
            });
        }

        // General ExprAgg: Tier-1 computes predicate + aggregate argument expressions, and passing
        // rows fold directly into VDBE's own `agg_step_fast` / `op_agg_step_slow`.
        let mut out_refs = Vec::new();
        let pred_out_idx = match fused_pred {
            Some(p) => {
                let idx = out_refs.len();
                out_refs.push(p);
                Some(idx)
            }
            None => None,
        };
        let mut steps = Vec::new();
        steps.try_reserve_exact(agg_step_refs.len()).ok()?;
        for (agg_pc, _, arg) in agg_step_refs {
            let arg_idx = match arg {
                None => None,
                Some(SymVal::Input(idx, _)) => {
                    let out_idx = out_refs.len();
                    out_refs.push(RefSlot::Input(idx));
                    Some(out_idx)
                }
                Some(SymVal::Op(idx, _)) => {
                    let out_idx = out_refs.len();
                    out_refs.push(RefSlot::Op(idx));
                    Some(out_idx)
                }
                Some(SymVal::ConstInt(v)) => {
                    let slot = eval_builder.emit_imm(v);
                    let out_idx = out_refs.len();
                    out_refs.push(slot);
                    Some(out_idx)
                }
                Some(SymVal::ConstReal(v)) => {
                    let idx = eval_builder.add_input(InputSource::ConstReal(v), ColumnType::Real);
                    let out_idx = out_refs.len();
                    out_refs.push(RefSlot::Input(idx));
                    Some(out_idx)
                }
                Some(SymVal::InvariantReg(r)) => {
                    let idx = eval_builder.add_input(InputSource::InvariantReg(r), ColumnType::Int);
                    let out_idx = out_refs.len();
                    out_refs.push(RefSlot::Input(idx));
                    Some(out_idx)
                }
                _ => return None,
            };
            steps.push((agg_pc, arg_idx));
        }
        if !allow_empty_agg_ops && eval_builder.ops.is_empty() && filter_stage.is_none() {
            return None;
        }
        let eval_stage = eval_builder.build(None, &out_refs)?;
        Some(VdbeJitLoop {
            cursor_id,
            head_pc: head,
            next_pc,
            fullscan,
            is_index,
            dialect,
            filter_stage,
            eval_stage,
            kind: LoopKind::ExprAgg {
                pred_out_idx,
                steps,
            },
        })
    }

    fn jump_target_of(insn: &Insn) -> Option<usize> {
        let off = match insn {
            Insn::Goto { target_pc }
            | Insn::Eq { target_pc, .. }
            | Insn::Ne { target_pc, .. }
            | Insn::Lt { target_pc, .. }
            | Insn::Le { target_pc, .. }
            | Insn::Gt { target_pc, .. }
            | Insn::Ge { target_pc, .. }
            | Insn::If { target_pc, .. }
            | Insn::IfNot { target_pc, .. }
            | Insn::IsNull { target_pc, .. }
            | Insn::NotNull { target_pc, .. }
            | Insn::IfPos { target_pc, .. }
            | Insn::DecrJumpZero { target_pc, .. } => target_pc,
            Insn::Rewind { pc_if_empty, .. } | Insn::Last { pc_if_empty, .. } => pc_if_empty,
            Insn::Next { pc_if_next, .. } => pc_if_next,
            Insn::Prev { pc_if_prev, .. } => pc_if_prev,
            Insn::Once {
                target_pc_when_reentered,
            } => target_pc_when_reentered,
            _ => return None,
        };
        resolved_offset(off)
    }

    fn resolve_reg(reg_state: &FxHashMap<usize, SymVal>, reg: usize) -> Option<SymVal> {
        match reg_state.get(&reg) {
            Some(SymVal::Invalidated) => None,
            Some(sym) => Some(sym.clone()),
            None => Some(SymVal::InvariantReg(reg)),
        }
    }

    fn lower_cmp_val(
        builder: &mut StageBuilder,
        reg_state: &FxHashMap<usize, SymVal>,
        op: CmpOp,
        lhs: usize,
        rhs: usize,
    ) -> Option<SymVal> {
        let l = resolve_reg(reg_state, lhs)?;
        let r = resolve_reg(reg_state, rhs)?;
        let slot = match StageBuilder::pair_type(&l, &r)? {
            ColumnType::Int => {
                let ls = builder.materialize_int(&l)?;
                let rs = builder.materialize_int(&r)?;
                builder.emit(RawOp::IntCmp(op, ls, rs), ColumnType::Int)
            }
            ColumnType::Real => {
                let ls = builder.materialize_real(&l)?;
                let rs = builder.materialize_real(&r)?;
                builder.emit(RawOp::RealCmp(op, ls, rs), ColumnType::Int)
            }
        };
        match slot {
            RefSlot::Op(idx) => Some(SymVal::Op(idx, ColumnType::Int)),
            RefSlot::Input(idx) => Some(SymVal::Input(idx, ColumnType::Int)),
        }
    }

    fn lower_branch_insn(
        insn: &Insn,
        builder: &mut StageBuilder,
        reg_state: &FxHashMap<usize, SymVal>,
    ) -> Option<Option<BranchCond>> {
        if let Some(parts) = cmp_insn_parts(insn) {
            if !cmp_flags_supported(parts.flags, parts.collation) {
                return None;
            }
            let target = resolved_offset(parts.target_pc)?;
            let l = resolve_reg(reg_state, parts.lhs)?;
            let r = resolve_reg(reg_state, parts.rhs)?;
            let (when_jump, when_fall) = match StageBuilder::pair_type(&l, &r)? {
                ColumnType::Int => {
                    let ls = builder.materialize_int(&l)?;
                    let rs = builder.materialize_int(&r)?;
                    let j = builder.emit(RawOp::IntCmp(parts.op, ls, rs), ColumnType::Int);
                    let f =
                        builder.emit(RawOp::IntCmp(invert_cmp(parts.op), ls, rs), ColumnType::Int);
                    (j, f)
                }
                ColumnType::Real => {
                    let ls = builder.materialize_real(&l)?;
                    let rs = builder.materialize_real(&r)?;
                    let j = builder.emit(RawOp::RealCmp(parts.op, ls, rs), ColumnType::Int);
                    let f = builder.emit(
                        RawOp::RealCmp(invert_cmp(parts.op), ls, rs),
                        ColumnType::Int,
                    );
                    (j, f)
                }
            };
            return Some(Some(BranchCond::Cond {
                target,
                jump_if_null: parts.flags.has_jump_if_null(),
                when_jump,
                when_fall,
            }));
        }
        match insn {
            Insn::Goto { target_pc } => {
                let target = resolved_offset(target_pc)?;
                Some(Some(BranchCond::Goto { target }))
            }
            Insn::If {
                reg,
                target_pc,
                jump_if_null,
            } => {
                let target = resolved_offset(target_pc)?;
                let v = resolve_reg(reg_state, *reg)?;
                let s = builder.materialize_int(&v)?;
                let not_s = builder.emit_not(s);
                Some(Some(BranchCond::Cond {
                    target,
                    jump_if_null: *jump_if_null,
                    when_jump: s,
                    when_fall: not_s,
                }))
            }
            Insn::IfNot {
                reg,
                target_pc,
                jump_if_null,
            } => {
                let target = resolved_offset(target_pc)?;
                let v = resolve_reg(reg_state, *reg)?;
                let s = builder.materialize_int(&v)?;
                let not_s = builder.emit_not(s);
                Some(Some(BranchCond::Cond {
                    target,
                    jump_if_null: *jump_if_null,
                    when_jump: not_s,
                    when_fall: s,
                }))
            }
            Insn::IsNull { reg, target_pc } => {
                let target = resolved_offset(target_pc)?;
                let v = resolve_reg(reg_state, *reg)?;
                let non_null = match v {
                    SymVal::Input(_, ColumnType::Real)
                    | SymVal::Op(_, ColumnType::Real)
                    | SymVal::ConstReal(_) => {
                        let s = builder.materialize_real(&v)?;
                        builder.emit(RawOp::RealCmp(CmpOp::Eq, s, s), ColumnType::Int)
                    }
                    _ => {
                        let s = builder.materialize_int(&v)?;
                        builder.emit(RawOp::IntCmp(CmpOp::Eq, s, s), ColumnType::Int)
                    }
                };
                let false_slot = builder.emit_imm(0);
                // Jumps on NULL (`jump_if_null = true`), never on non-null (`when_jump = 0`),
                // falls through iff non-null (`when_fall = (s == s)`).
                Some(Some(BranchCond::Cond {
                    target,
                    jump_if_null: true,
                    when_jump: false_slot,
                    when_fall: non_null,
                }))
            }
            Insn::NotNull { reg, target_pc } => {
                let target = resolved_offset(target_pc)?;
                let v = resolve_reg(reg_state, *reg)?;
                let non_null = match v {
                    SymVal::Input(_, ColumnType::Real)
                    | SymVal::Op(_, ColumnType::Real)
                    | SymVal::ConstReal(_) => {
                        let s = builder.materialize_real(&v)?;
                        builder.emit(RawOp::RealCmp(CmpOp::Eq, s, s), ColumnType::Int)
                    }
                    _ => {
                        let s = builder.materialize_int(&v)?;
                        builder.emit(RawOp::IntCmp(CmpOp::Eq, s, s), ColumnType::Int)
                    }
                };
                let false_slot = builder.emit_imm(0);
                Some(Some(BranchCond::Cond {
                    target,
                    jump_if_null: false,
                    when_jump: non_null,
                    when_fall: false_slot,
                }))
            }
            _ => Some(None),
        }
    }

    fn input_is_shared(
        ops: &[RawOp],
        reg_state: &FxHashMap<usize, SymVal>,
        register: usize,
        input_idx: usize,
    ) -> bool {
        let is_idx = |r: RefSlot| matches!(r, RefSlot::Input(i) if i == input_idx);
        let used_by_op = ops.iter().any(|op| match *op {
            RawOp::Imm(_) => false,
            RawOp::Neg(a) | RawOp::Int4Neg(a) | RawOp::RealNeg(a) => is_idx(a),
            RawOp::IntArith(_, a, b)
            | RawOp::Int4Arith(_, a, b)
            | RawOp::RealArith(_, a, b)
            | RawOp::IntCmp(_, a, b)
            | RawOp::Int4Cmp(_, a, b)
            | RawOp::RealCmp(_, a, b)
            | RawOp::And(a, b) => is_idx(a) || is_idx(b),
        });
        used_by_op
            || reg_state.iter().any(|(&r, sym)| {
                r != register && matches!(sym, SymVal::Input(i, _) if *i == input_idx)
            })
    }

    struct LowerCtx<'a> {
        insns: &'a [(Insn, usize)],
        end: usize,
        cursor_id: usize,
        table: &'a crate::schema::BTreeTable,
        dialect: Dialect,
    }

    fn lower_expr_insn(
        ctx: &LowerCtx<'_>,
        pc: usize,
        builder: &mut StageBuilder,
        reg_state: &mut FxHashMap<usize, SymVal>,
        written_at: &mut FxHashMap<usize, usize>,
    ) -> Option<usize> {
        let LowerCtx {
            insns,
            end,
            cursor_id,
            table,
            dialect,
        } = *ctx;
        let (insn, _) = insns.get(pc)?;
        match insn {
            Insn::Noop => Some(1),
            Insn::Column {
                cursor_id: c,
                column,
                dest,
                default,
            } => {
                if *c != cursor_id {
                    return None;
                }
                let col_aff = table.columns().get(*column)?.affinity();
                let next_is_real_aff = pc.checked_add(1).is_some_and(|next| {
                    next < end
                        && matches!(
                            insns.get(next),
                            Some((Insn::RealAffinity { register }, _)) if *register == *dest
                        )
                });
                let (ty, real_affinity) = if next_is_real_aff {
                    (ColumnType::Real, true)
                } else if col_aff == Affinity::Real {
                    (ColumnType::Real, false)
                } else if matches!(
                    col_aff,
                    Affinity::Integer | Affinity::Numeric | Affinity::None
                ) {
                    (ColumnType::Int, false)
                } else {
                    return None;
                };
                let idx = builder.add_input(
                    InputSource::Column {
                        column: *column,
                        default: default.clone(),
                        real_affinity,
                    },
                    ty,
                );
                reg_state.insert(*dest, SymVal::Input(idx, ty));
                written_at.insert(*dest, pc);
                Some(if next_is_real_aff { 2 } else { 1 })
            }
            Insn::ColumnRange {
                cursor_id: c,
                start_column,
                dest,
                defaults,
            } => {
                if *c != cursor_id {
                    return None;
                }
                for (offset, default) in defaults.iter().enumerate() {
                    let column = start_column.checked_add(offset)?;
                    let reg = dest.checked_add(offset)?;
                    let col_aff = table.columns().get(column)?.affinity();
                    let (ty, real_affinity) = if col_aff == Affinity::Real {
                        (ColumnType::Real, false)
                    } else if matches!(
                        col_aff,
                        Affinity::Integer | Affinity::Numeric | Affinity::None
                    ) {
                        (ColumnType::Int, false)
                    } else {
                        return None;
                    };
                    let idx = builder.add_input(
                        InputSource::Column {
                            column,
                            default: default.clone(),
                            real_affinity,
                        },
                        ty,
                    );
                    reg_state.insert(reg, SymVal::Input(idx, ty));
                    written_at.insert(reg, pc);
                }
                Some(1)
            }
            Insn::RealAffinity { register } => match reg_state.get(register).cloned() {
                Some(SymVal::Input(idx, ColumnType::Real)) => {
                    match builder.inputs.get(idx) {
                        Some((
                            InputSource::Column {
                                real_affinity: true,
                                ..
                            },
                            ColumnType::Real,
                        )) => return Some(1),
                        Some((InputSource::Column { .. }, ColumnType::Real)) => {}
                        _ => return None,
                    }
                    if input_is_shared(&builder.ops, reg_state, *register, idx) {
                        return None;
                    }
                    if let Some((InputSource::Column { real_affinity, .. }, _)) =
                        builder.inputs.get_mut(idx)
                    {
                        *real_affinity = true;
                        Some(1)
                    } else {
                        None
                    }
                }
                Some(SymVal::Input(idx, ColumnType::Int)) => {
                    if input_is_shared(&builder.ops, reg_state, *register, idx) {
                        return None;
                    }
                    let (src, ty) = builder.inputs.get_mut(idx)?;
                    if let InputSource::Column { real_affinity, .. } = src {
                        *real_affinity = true;
                        *ty = ColumnType::Real;
                        reg_state.insert(*register, SymVal::Input(idx, ColumnType::Real));
                        Some(1)
                    } else {
                        None
                    }
                }
                _ => None,
            },
            Insn::RowId { cursor_id: c, dest } => {
                if *c != cursor_id || !table.has_rowid {
                    return None;
                }
                let idx = builder.add_input(InputSource::RowId, ColumnType::Int);
                reg_state.insert(*dest, SymVal::Input(idx, ColumnType::Int));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Integer { value, dest } => {
                reg_state.insert(*dest, SymVal::ConstInt(*value));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Real { value, dest } => {
                reg_state.insert(*dest, SymVal::ConstReal(*value));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Null { dest, dest_end } => {
                let end_reg = dest_end.unwrap_or(*dest);
                for reg in *dest..=end_reg {
                    reg_state.insert(reg, SymVal::ConstNull);
                    written_at.insert(reg, pc);
                }
                Some(1)
            }
            Insn::Variable { index, dest } => {
                reg_state.insert(*dest, SymVal::Param(*index));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Copy {
                src_reg,
                dst_reg,
                extra_amount,
            } => {
                for k in 0..=*extra_amount {
                    let s = src_reg.checked_add(k)?;
                    let d = dst_reg.checked_add(k)?;
                    let val = resolve_reg(reg_state, s)?;
                    reg_state.insert(d, val);
                    written_at.insert(d, pc);
                }
                Some(1)
            }
            Insn::Move {
                source_reg,
                dest_reg,
                count,
            } => {
                for k in 0..*count {
                    let s = source_reg.checked_add(k)?;
                    let d = dest_reg.checked_add(k)?;
                    let val = resolve_reg(reg_state, s)?;
                    reg_state.insert(d, val);
                    reg_state.insert(s, SymVal::ConstNull);
                    written_at.insert(d, pc);
                    written_at.insert(s, pc);
                }
                Some(1)
            }
            Insn::Add { lhs, rhs, dest }
            | Insn::Subtract { lhs, rhs, dest }
            | Insn::Multiply { lhs, rhs, dest }
            | Insn::Divide { lhs, rhs, dest } => {
                let op = match insn {
                    Insn::Add { .. } => ArithOp::Add,
                    Insn::Subtract { .. } => ArithOp::Sub,
                    Insn::Multiply { .. } => ArithOp::Mul,
                    Insn::Divide { .. } => ArithOp::Div,
                    _ => return None,
                };
                let l = resolve_reg(reg_state, *lhs)?;
                let r = resolve_reg(reg_state, *rhs)?;
                if op == ArithOp::Sub && matches!(l, SymVal::ConstInt(0)) {
                    if let Some(rs) = builder.materialize_int(&r) {
                        let out = builder.emit(RawOp::Neg(rs), ColumnType::Int);
                        if dialect == Dialect::Postgres {
                            builder.has_faulting_pg_op = true;
                        }
                        if let RefSlot::Op(idx) = out {
                            reg_state.insert(*dest, SymVal::Op(idx, ColumnType::Int));
                            written_at.insert(*dest, pc);
                            return Some(1);
                        }
                    }
                }
                let ty = StageBuilder::pair_type(&l, &r)?;
                let out = match ty {
                    ColumnType::Int => {
                        let ls = builder.materialize_int(&l)?;
                        let rs = builder.materialize_int(&r)?;
                        if dialect == Dialect::Postgres {
                            builder.has_faulting_pg_op = true;
                        }
                        builder.emit(RawOp::IntArith(op, ls, rs), ColumnType::Int)
                    }
                    ColumnType::Real => {
                        let ls = builder.materialize_real(&l)?;
                        let rs = builder.materialize_real(&r)?;
                        if dialect == Dialect::Postgres {
                            builder.has_faulting_pg_op = true;
                        }
                        builder.emit(RawOp::RealArith(op, ls, rs), ColumnType::Real)
                    }
                };
                if let RefSlot::Op(idx) = out {
                    reg_state.insert(*dest, SymVal::Op(idx, ty));
                    written_at.insert(*dest, pc);
                    Some(1)
                } else {
                    None
                }
            }
            Insn::Function {
                start_reg,
                dest,
                func,
                ..
            } => {
                let Func::Dialect(name) = &func.func else {
                    return None;
                };
                let pg_op = pg_int8_op(name, func.arg_count)?;
                let (out, out_ty) = match pg_op {
                    PgProcOp::Int8Neg => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let sa = builder.materialize_int(&a)?;
                        builder.has_faulting_pg_op = true;
                        (
                            builder.emit(RawOp::Neg(sa), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Int8Arith(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_int(&a)?;
                        let sb = builder.materialize_int(&b)?;
                        builder.has_faulting_pg_op = true;
                        (
                            builder.emit(RawOp::IntArith(op, sa, sb), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Int8Cmp(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_int(&a)?;
                        let sb = builder.materialize_int(&b)?;
                        (
                            builder.emit(RawOp::IntCmp(op, sa, sb), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Int4Neg => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let sa = builder.materialize_int(&a)?;
                        builder.has_faulting_pg_op = true;
                        (
                            builder.emit(RawOp::Int4Neg(sa), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Int4Arith(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_int(&a)?;
                        let sb = builder.materialize_int(&b)?;
                        builder.has_faulting_pg_op = true;
                        (
                            builder.emit(RawOp::Int4Arith(op, sa, sb), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Int4Cmp(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_int(&a)?;
                        let sb = builder.materialize_int(&b)?;
                        (
                            builder.emit(RawOp::Int4Cmp(op, sa, sb), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                    PgProcOp::Float8Neg => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let sa = builder.materialize_real(&a)?;
                        (
                            builder.emit(RawOp::RealNeg(sa), ColumnType::Real),
                            ColumnType::Real,
                        )
                    }
                    PgProcOp::Float8Arith(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_real(&a)?;
                        let sb = builder.materialize_real(&b)?;
                        builder.has_faulting_pg_op = true;
                        (
                            builder.emit(RawOp::RealArith(op, sa, sb), ColumnType::Real),
                            ColumnType::Real,
                        )
                    }
                    PgProcOp::Float8Cmp(op) => {
                        let a = resolve_reg(reg_state, *start_reg)?;
                        let b = resolve_reg(reg_state, start_reg.checked_add(1)?)?;
                        let sa = builder.materialize_real(&a)?;
                        let sb = builder.materialize_real(&b)?;
                        (
                            builder.emit(RawOp::RealCmp(op, sa, sb), ColumnType::Int),
                            ColumnType::Int,
                        )
                    }
                };
                if let RefSlot::Op(idx) = out {
                    reg_state.insert(*dest, SymVal::Op(idx, out_ty));
                    written_at.insert(*dest, pc);
                    Some(1)
                } else {
                    None
                }
            }
            Insn::And { lhs, rhs, dest } => {
                let l = resolve_reg(reg_state, *lhs)?;
                let r = resolve_reg(reg_state, *rhs)?;
                let ls = builder.materialize_int(&l)?;
                let rs = builder.materialize_int(&r)?;
                let RefSlot::Op(idx) = builder.emit(RawOp::And(ls, rs), ColumnType::Int) else {
                    return None;
                };
                reg_state.insert(*dest, SymVal::Op(idx, ColumnType::Int));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Or { lhs, rhs, dest } => {
                let l = resolve_reg(reg_state, *lhs)?;
                let r = resolve_reg(reg_state, *rhs)?;
                let ls = builder.materialize_int(&l)?;
                let rs = builder.materialize_int(&r)?;
                let RefSlot::Op(idx) = builder.emit_or(ls, rs) else {
                    return None;
                };
                reg_state.insert(*dest, SymVal::Op(idx, ColumnType::Int));
                written_at.insert(*dest, pc);
                Some(1)
            }
            Insn::Not { reg, dest } => {
                let v = resolve_reg(reg_state, *reg)?;
                let sv = builder.materialize_int(&v)?;
                let RefSlot::Op(idx) = builder.emit_not(sv) else {
                    return None;
                };
                reg_state.insert(*dest, SymVal::Op(idx, ColumnType::Int));
                written_at.insert(*dest, pc);
                Some(1)
            }
            _ => None,
        }
    }

    /// Flat backward CFG-to-predicate synthesis over `head..body_pc` (zero recursion).
    /// Preserves exact SQL 3-valued logic across arbitrary `AND`/`OR` combinations, declining any
    /// branch polarity that accepts NULL (e.g. `IS NULL`).
    fn build_filter_predicate(
        head: usize,
        body_pc: usize,
        next_pc: usize,
        branches: &FxHashMap<usize, BranchCond>,
        builder: &mut StageBuilder,
    ) -> Option<RefSlot> {
        let mut nodes: Vec<PredNode> = vec![PredNode::True, PredNode::False];
        let true_id = 0usize;
        let false_id = 1usize;

        let make_atom = |nodes: &mut Vec<PredNode>, r: RefSlot| -> Option<usize> {
            let RefSlot::Op(op_idx) = r else {
                return None;
            };
            let id = nodes.len();
            nodes.push(PredNode::Atom(op_idx));
            Some(id)
        };
        let make_and = |nodes: &mut Vec<PredNode>, a: usize, b: usize| -> usize {
            if a == false_id || b == false_id {
                return false_id;
            }
            if a == true_id {
                return b;
            }
            if b == true_id {
                return a;
            }
            let id = nodes.len();
            nodes.push(PredNode::And(a, b));
            id
        };
        let make_or = |nodes: &mut Vec<PredNode>, a: usize, b: usize| -> usize {
            if a == true_id || b == true_id {
                return true_id;
            }
            if a == false_id {
                return b;
            }
            if b == false_id {
                return a;
            }
            let id = nodes.len();
            nodes.push(PredNode::Or(a, b));
            id
        };

        let len = body_pc.checked_sub(head)?.checked_add(1)?;
        let mut accept: Vec<usize> = vec![true_id; len];
        let pc_slot = |pc: usize| -> Option<usize> {
            if pc == next_pc {
                return Some(usize::MAX);
            }
            pc.checked_sub(head)
        };
        let get_accept = |accept: &[usize], pc: usize| -> Option<usize> {
            let s = pc_slot(pc)?;
            if s == usize::MAX {
                Some(false_id)
            } else {
                accept.get(s).copied()
            }
        };

        for pc in (head..body_pc).rev() {
            let fall = get_accept(&accept, pc.checked_add(1)?)?;
            let cur = match branches.get(&pc) {
                None => fall,
                Some(BranchCond::Goto { target }) => get_accept(&accept, *target)?,
                Some(BranchCond::Cond {
                    target,
                    jump_if_null,
                    when_jump,
                    when_fall,
                }) => {
                    let taken = get_accept(&accept, *target)?;
                    if taken == fall {
                        fall
                    } else if *jump_if_null && taken == false_id {
                        let a = make_atom(&mut nodes, *when_fall)?;
                        make_and(&mut nodes, a, fall)
                    } else if !*jump_if_null && taken == true_id {
                        let a = make_atom(&mut nodes, *when_jump)?;
                        make_or(&mut nodes, a, fall)
                    } else if !*jump_if_null && fall == false_id {
                        let a = make_atom(&mut nodes, *when_jump)?;
                        make_and(&mut nodes, a, taken)
                    } else if *jump_if_null {
                        // Shape `(p1 AND p2) OR (p3 AND p4)`: `fall` is `OR(X, taken)`.
                        match nodes.get(fall).copied()? {
                            PredNode::Or(x, y) if y == taken => {
                                let a = make_atom(&mut nodes, *when_fall)?;
                                let left = make_and(&mut nodes, a, x);
                                make_or(&mut nodes, left, taken)
                            }
                            PredNode::Or(x, y) if x == taken => {
                                let a = make_atom(&mut nodes, *when_fall)?;
                                let right = make_and(&mut nodes, a, y);
                                make_or(&mut nodes, taken, right)
                            }
                            _ => return None,
                        }
                    } else {
                        // Shape `(p1 OR p2) AND p3`: `fall` is `AND(Y, taken)`.
                        match nodes.get(fall).copied()? {
                            PredNode::And(x, y) if y == taken => {
                                let a = make_atom(&mut nodes, *when_jump)?;
                                let left = make_or(&mut nodes, a, x);
                                make_and(&mut nodes, left, taken)
                            }
                            PredNode::And(x, y) if x == taken => {
                                let a = make_atom(&mut nodes, *when_jump)?;
                                let right = make_or(&mut nodes, a, y);
                                make_and(&mut nodes, taken, right)
                            }
                            _ => return None,
                        }
                    }
                }
            };
            let idx = pc.checked_sub(head)?;
            if let Some(slot) = accept.get_mut(idx) {
                *slot = cur;
            }
        }

        // Materialize the root `PredNode` bottom-up (since children always have smaller indices
        // than parents in `nodes`, one flat loop in `0..nodes.len()` evaluates every node!).
        let root = accept.first().copied()?;
        let mut evaluated: Vec<Option<RefSlot>> = vec![None; nodes.len()];
        for idx in 0..nodes.len() {
            let val = match nodes.get(idx).copied()? {
                PredNode::True => builder.emit_imm(1),
                PredNode::False => builder.emit_imm(0),
                PredNode::Atom(op_idx) => RefSlot::Op(op_idx),
                PredNode::And(a, b) => {
                    let sa = evaluated.get(a).and_then(|v| *v)?;
                    let sb = evaluated.get(b).and_then(|v| *v)?;
                    builder.emit(RawOp::And(sa, sb), ColumnType::Int)
                }
                PredNode::Or(a, b) => {
                    let sa = evaluated.get(a).and_then(|v| *v)?;
                    let sb = evaluated.get(b).and_then(|v| *v)?;
                    builder.emit_or(sa, sb)
                }
            };
            if let Some(slot) = evaluated.get_mut(idx) {
                *slot = Some(val);
            }
        }
        evaluated.get(root).and_then(|v| *v)
    }

    pub(crate) fn kernel_error_to_limbo(err: KernelError, dialect: Dialect) -> LimboError {
        match (err, dialect) {
            (KernelError::IntegerOverflow, _) => LimboError::IntegerOverflow,
            (KernelError::NumericValueOutOfRange, Dialect::Postgres) => LimboError::Postgres {
                sqlstate: "22003",
                message: "bigint out of range".to_string(),
            },
            (KernelError::Int4OutOfRange, Dialect::Postgres) => LimboError::Postgres {
                sqlstate: "22003",
                message: "integer out of range".to_string(),
            },
            (KernelError::DivisionByZero, Dialect::Postgres) => LimboError::Postgres {
                sqlstate: "22012",
                message: "division by zero".to_string(),
            },
            (KernelError::InvalidInt4, _) => {
                LimboError::Corrupt("a stored value isn't one of type 23".to_string())
            }
            (
                KernelError::NumericValueOutOfRange | KernelError::Int4OutOfRange,
                Dialect::Sqlite,
            ) => LimboError::IntegerOverflow,
            (KernelError::DivisionByZero, Dialect::Sqlite) => {
                LimboError::InternalError("unexpected sqlite division error".to_string())
            }
            (KernelError::Plan(p), _) => {
                LimboError::InternalError(format!("jit plan error: {p:?}"))
            }
        }
    }

    pub(crate) fn cell_to_value(cell: Cell) -> Value {
        match cell {
            Cell::Null => Value::Null,
            Cell::Int(i) => Value::from_i64(i),
            Cell::Real(f) => Value::from_f64(f),
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum EncodedCell {
        Int(Option<i64>),
        Real(Option<f64>),
    }

    /// How `ColumnType::Real` handles a `Numeric::Integer(i)` value at runtime.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum IntToReal {
        /// Refuse integer values (bail to VDBE): VDBE did not apply `RealAffinity` to this slot.
        Forbid,
        /// Convert only integers exact in IEEE-754 binary64 (no rounding), preserving exact
        /// int-vs-real ordering for bound parameters and loop-invariant registers.
        ExactOnly,
        /// Convert any integer via `i as f64`, matching VDBE's `Insn::RealAffinity`.
        LossyAffinity,
    }

    fn encode_value(val: &Value, ty: ColumnType, int_to_real: IntToReal) -> Option<EncodedCell> {
        match (ty, val) {
            (ColumnType::Int, Value::Null) => Some(EncodedCell::Int(None)),
            (ColumnType::Int, Value::Numeric(Numeric::Integer(i))) => {
                Some(EncodedCell::Int(Some(*i)))
            }
            (ColumnType::Real, Value::Null) => Some(EncodedCell::Real(None)),
            (ColumnType::Real, Value::Numeric(Numeric::Float(f))) => {
                Some(EncodedCell::Real(Some(f64::from(*f))))
            }
            (ColumnType::Real, Value::Numeric(Numeric::Integer(i))) => match int_to_real {
                IntToReal::Forbid => None,
                IntToReal::ExactOnly => exact_i64_to_f64(*i).map(|f| EncodedCell::Real(Some(f))),
                IntToReal::LossyAffinity => Some(EncodedCell::Real(Some(*i as f64))),
            },
            _ => None,
        }
    }

    fn resolve_stage_row(
        inputs: &[(InputSource, ColumnType)],
        values: &[Value],
        rowid: Option<i64>,
        registers: &[Register],
        parameters: &[Value],
        scratch: &mut Vec<EncodedCell>,
    ) -> bool {
        scratch.clear();
        for (source, ty) in inputs {
            let encoded = match source {
                InputSource::Column {
                    column,
                    default,
                    real_affinity,
                } => {
                    let val = match values.get(*column) {
                        Some(v) => v,
                        None => match default {
                            Some(d) => d,
                            None => &Value::Null,
                        },
                    };
                    let mode = if *real_affinity {
                        IntToReal::LossyAffinity
                    } else {
                        IntToReal::Forbid
                    };
                    encode_value(val, *ty, mode)
                }
                InputSource::RowId => match (*ty, rowid) {
                    (ColumnType::Int, Some(id)) => Some(EncodedCell::Int(Some(id))),
                    (ColumnType::Int, None) => Some(EncodedCell::Int(None)),
                    _ => None,
                },
                InputSource::InvariantReg(reg) => match registers.get(*reg) {
                    Some(Register::Value(val)) => encode_value(val, *ty, IntToReal::ExactOnly),
                    _ => None,
                },
                InputSource::Param(index) => {
                    let val = index
                        .get()
                        .checked_sub(1)
                        .and_then(|i| parameters.get(i))
                        .unwrap_or(&Value::Null);
                    encode_value(val, *ty, IntToReal::ExactOnly)
                }
                InputSource::ConstReal(v) => match *ty {
                    ColumnType::Real => Some(EncodedCell::Real(Some(*v))),
                    ColumnType::Int => None,
                },
            };
            match encoded {
                Some(cell) => scratch.push(cell),
                None => return false,
            }
        }
        true
    }

    fn write_encoded_row(
        batch: &mut Batch,
        row: usize,
        encoded: &[EncodedCell],
    ) -> Result<(), LimboError> {
        for (slot, cell) in encoded.iter().enumerate() {
            let slot_u16 = u16::try_from(slot)
                .map_err(|_| LimboError::InternalError("jit slot overflow".to_string()))?;
            let res = match *cell {
                EncodedCell::Int(v) => batch.set_int(slot_u16, row, v),
                EncodedCell::Real(v) => batch.set_real(slot_u16, row, v),
            };
            res.map_err(|e| LimboError::InternalError(format!("jit batch write: {e:?}")))?;
        }
        Ok(())
    }

    fn copy_batch_row(
        src: &Batch,
        src_row: usize,
        dst: &mut Batch,
        dst_row: usize,
    ) -> Result<(), LimboError> {
        for slot in 0..src.inputs {
            let slot_u16 = u16::try_from(slot)
                .map_err(|_| LimboError::InternalError("jit slot overflow".to_string()))?;
            let res = match src.read_cell(slot, src_row) {
                Cell::Null => match src.types.get(slot) {
                    Some(ColumnType::Int) => dst.set_int(slot_u16, dst_row, None),
                    Some(ColumnType::Real) => dst.set_real(slot_u16, dst_row, None),
                    None => Ok(()),
                },
                Cell::Int(v) => dst.set_int(slot_u16, dst_row, Some(v)),
                Cell::Real(v) => dst.set_real(slot_u16, dst_row, Some(v)),
            };
            res.map_err(|e| LimboError::InternalError(format!("jit batch copy: {e:?}")))?;
        }
        Ok(())
    }

    fn write_fused_agg_registers(
        program: &Program,
        state: &mut ProgramState,
        targets: &[AggTarget],
        agg: &AggValues,
    ) -> Result<(), LimboError> {
        let exact_sums = program.connection.real_sums() == crate::RealSums::Exact;
        for target in targets {
            let mut payload = crate::alloc::vec![];
            match target.kind {
                AggTargetKind::CountStar => {
                    let count =
                        i64::try_from(agg.count_star).map_err(|_| LimboError::IntegerOverflow)?;
                    payload.try_reserve_exact(1)?;
                    payload.push(Value::from_i64(count));
                }
                AggTargetKind::CountInvariant(inv_reg) => {
                    let is_null = state
                        .registers
                        .get(inv_reg)
                        .is_none_or(|r| matches!(r.get_value(), Value::Null));
                    let count = if is_null {
                        0
                    } else {
                        i64::try_from(agg.count_star).map_err(|_| LimboError::IntegerOverflow)?
                    };
                    payload.try_reserve_exact(1)?;
                    payload.push(Value::from_i64(count));
                }
                AggTargetKind::Count => {
                    let count =
                        i64::try_from(agg.count).map_err(|_| LimboError::IntegerOverflow)?;
                    payload.try_reserve_exact(1)?;
                    payload.push(Value::from_i64(count));
                }
                AggTargetKind::Sum => {
                    let count =
                        i64::try_from(agg.count).map_err(|_| LimboError::IntegerOverflow)?;
                    let acc = match agg.sum {
                        Sum::Null => Value::Null,
                        Sum::Int(v) => Value::from_i64(v),
                        Sum::Real(v) => Value::from_f64(v),
                        Sum::Numeric(v) => Value::from_i64(
                            i64::try_from(v).map_err(|_| LimboError::IntegerOverflow)?,
                        ),
                    };
                    let extra = usize::from(exact_sums);
                    payload.try_reserve_exact(5usize.saturating_add(extra))?;
                    payload.push(acc);
                    payload.push(Value::from_f64(0.0));
                    payload.push(Value::from_i64(0));
                    payload.push(Value::from_i64(0));
                    payload.push(Value::from_i64(count));
                    if exact_sums {
                        payload.push(Value::from_i64(1));
                    }
                }
                AggTargetKind::Min => {
                    payload.try_reserve_exact(1)?;
                    payload.push(cell_to_value(agg.min));
                }
                AggTargetKind::Max => {
                    payload.try_reserve_exact(1)?;
                    payload.push(cell_to_value(agg.max));
                }
            }
            let reg = state
                .registers
                .get_mut(target.acc_reg)
                .ok_or_else(|| LimboError::InternalError("jit agg register out of range".into()))?;
            *reg = Register::Aggregate(AggContext::Builtin(payload));
        }
        Ok(())
    }

    pub(crate) fn init_empty_expr_agg_registers(
        program: &Program,
        state: &mut ProgramState,
        steps: &[(usize, Option<usize>)],
    ) -> Result<(), LimboError> {
        let exact_sums = program.connection.real_sums() == crate::RealSums::Exact;
        for &(agg_pc, _) in steps {
            let Some((Insn::AggStep { data }, _)) = program.insns.get(agg_pc) else {
                return Err(LimboError::InternalError(
                    "jit expr agg target pc is not AggStep".into(),
                ));
            };
            let reg = state
                .registers
                .get_mut(data.acc_reg)
                .ok_or_else(|| LimboError::InternalError("jit agg register out of range".into()))?;
            if matches!(reg, Register::Aggregate(_)) {
                continue;
            }
            if let AccumulatorFunc::Agg(agg_func) = &data.func {
                let mut payload = crate::alloc::vec![];
                init_agg_payload(agg_func, &mut payload)?;
                if exact_sums && matches!(agg_func, AggFunc::Sum) {
                    payload.try_reserve_exact(1)?;
                    payload.push(Value::from_i64(1));
                }
                *reg = Register::Aggregate(AggContext::Builtin(payload));
            }
        }
        Ok(())
    }

    pub(crate) fn step_vdbe_agg_slow(
        program: &Program,
        state: &mut ProgramState,
        data: &AggStepData,
    ) -> Result<(), Box<LimboError>> {
        let saved_pc = state.pc;
        let res = op_agg_step_slow(program, state, data);
        state.pc = saved_pc;
        match res? {
            InsnFunctionStepResult::Step => Ok(()),
            InsnFunctionStepResult::IO => Err(Box::new(LimboError::InternalError(
                "jit agg step suspended on unexpected IO".into(),
            ))),
            InsnFunctionStepResult::Row => Err(Box::new(LimboError::InternalError(
                "jit agg step yielded unexpected row".into(),
            ))),
            InsnFunctionStepResult::Done => Err(Box::new(LimboError::InternalError(
                "jit agg step halted unexpectedly".into(),
            ))),
        }
    }

    /// Entry hook called from [`crate::vdbe::execute::op_rewind`] right after `Rewind` positions
    /// the cursor on row 0. Returns `Ok(None)` when the loop is ineligible so normal VDBE runs.
    /// When eligible, installs `state.jit_active` and yields `Step` so `Program::normal_step`'s
    /// `'io_check` loop drives `step_active_jit` under `periodic_checks`.
    pub(crate) fn try_enter_rewind_jit(
        program: &Program,
        state: &mut ProgramState,
        cursor_id: usize,
        _pager: &Arc<Pager>,
    ) -> Result<Option<InsnFunctionStepResult>, Box<LimboError>> {
        if program.is_subprogram || !state.skip_walks.is_empty() || state.jit_active.is_some() {
            return Ok(None);
        }
        let rewind_pc =
            usize::try_from(state.pc).map_err(|_| Box::new(LimboError::IntegerOverflow))?;

        // On platforms where `leaf_batch` decodes B-tree leaves (Linux/macOS), defer eligible
        // `FusedLoop` scans on `Cursor::BTree` to `leaf_batch::fused::run` only when the cursor
        // can actually serve a leaf window (`table_leaf_under_cursor().is_some()`); otherwise
        // (e.g. `has_peers` is set by another open cursor on the same table) stay in `vdbe_loop`
        // copy-and-patch JIT rather than falling all the way back to scalar VDBE.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(leaf_plan) = program.leaf_batch_plan.as_deref() {
            if let Some((
                Insn::Rewind {
                    cursor_id: rcid,
                    pc_if_empty,
                },
                _,
            )) = program.insns.get(rewind_pc)
            {
                if *rcid == cursor_id {
                    if let Some(next_pc) =
                        resolved_offset(pc_if_empty).and_then(|end| end.checked_sub(1))
                    {
                        if leaf_plan.fused_loop(next_pc).is_some()
                            && matches!(
                                state.cursors.get(cursor_id),
                                Some(Some(Cursor::BTree(cursor, ..)))
                                    if cursor.table_leaf_under_cursor().is_some()
                            )
                        {
                            return Ok(None);
                        }
                    }
                }
            }
        }

        let tracks_reads = match state.cursors.get(cursor_id) {
            Some(Some(Cursor::BTree(cursor, _))) => cursor.tracks_reads(),
            Some(Some(Cursor::Dyn(cursor, _))) => cursor.tracks_reads(),
            _ => return Ok(None),
        };

        // Analyze once per prepared program; cached on `ProgramState` across `reset()`.
        let entry = state.jit_loops.entry(rewind_pc).or_insert_with(|| {
            match analyze_rewind_loop(program, rewind_pc) {
                Some(loop_plan) => VdbeJitLoopState::Eligible {
                    loop_plan: Box::new(loop_plan),
                    filter_interp_ns: 0,
                    filter_kernel: None,
                    eval_interp_ns: 0,
                    eval_kernel: None,
                },
                None => VdbeJitLoopState::Ineligible,
            }
        });

        let (loop_plan, filter_interp_ns, filter_kernel, eval_interp_ns, eval_kernel) = match entry
        {
            // A projection yields each row to a consumer that may stop there (a portal's row
            // count, `FOR UPDATE ... SKIP LOCKED`, a dropped statement). Every row a cursor that
            // tracks its reads moves onto joins its transaction's reads validated at commit (SSI,
            // `storage/versioned/cursor.rs`), so a batch read past the yielded row would keep
            // reads the interpreter never makes: the interpreter runs such a projection. An
            // aggregate reads every row before it yields.
            VdbeJitLoopState::Eligible { loop_plan, .. }
                if tracks_reads && matches!(loop_plan.kind, LoopKind::Project { .. }) =>
            {
                return Ok(None)
            }
            VdbeJitLoopState::Eligible {
                loop_plan,
                filter_interp_ns,
                filter_kernel,
                eval_interp_ns,
                eval_kernel,
            } => (
                (**loop_plan).clone(),
                *filter_interp_ns,
                *filter_kernel,
                *eval_interp_ns,
                *eval_kernel,
            ),
            VdbeJitLoopState::Ineligible | VdbeJitLoopState::FusedLeaf(_) => return Ok(None),
        };

        let executor = program.connection.db.jit_executor();
        let max_slots = loop_plan
            .filter_stage
            .as_ref()
            .map_or(0, |s| s.plan.slots())
            .max(loop_plan.eval_stage.plan.slots());
        let batch_rows = Executor::l1_batch_rows(max_slots);
        let filter_batch =
            match &loop_plan.filter_stage {
                Some(stage) => Some(Batch::new(&stage.plan, batch_rows).map_err(|e| {
                    Box::new(LimboError::InternalError(format!("jit batch: {e:?}")))
                })?),
                None => None,
            };
        let eval_batch = Batch::new(&loop_plan.eval_stage.plan, batch_rows)
            .map_err(|e| Box::new(LimboError::InternalError(format!("jit batch: {e:?}"))))?;

        state.jit_active = Some(Box::new(ActiveVdbeJitScan {
            rewind_pc,
            loop_plan,
            executor,
            filter_interp_ns,
            filter_kernel,
            eval_interp_ns,
            eval_kernel,
            filter_batch,
            eval_batch,
            batch_rows,
            fused_agg: AggState::default(),
            filter_batches_run: 0,
            eval_batches_run: 0,
            phase: ScanPhase::ReadingCurrentRow,
            ready_rows: VecDeque::new(),
            filter_scratch: Vec::new(),
            eval_scratch: Vec::new(),
            pending_error: None,
            pending_io: None,
        }));

        Ok(Some(InsnFunctionStepResult::Step))
    }

    fn save_back_loop_state(state: &mut ProgramState, active: &ActiveVdbeJitScan) {
        if let Some(VdbeJitLoopState::Eligible {
            filter_interp_ns,
            filter_kernel,
            eval_interp_ns,
            eval_kernel,
            ..
        }) = state.jit_loops.get_mut(&active.rewind_pc)
        {
            *filter_interp_ns = active.filter_interp_ns;
            *filter_kernel = active.filter_kernel;
            *eval_interp_ns = active.eval_interp_ns;
            *eval_kernel = active.eval_kernel;
        }
    }

    fn emit_ready_row(
        state: &mut ProgramState,
        result_start: usize,
        result_count: usize,
        row_values: Vec<Value>,
    ) -> Result<InsnFunctionStepResult, Box<LimboError>> {
        let end = result_start
            .checked_add(result_count)
            .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
        let regs = state.registers.get_mut(result_start..end).ok_or_else(|| {
            Box::new(LimboError::InternalError(
                "jit result registers out of range".into(),
            ))
        })?;
        for (reg, val) in regs.iter_mut().zip(row_values) {
            *reg = Register::Value(val);
        }
        let ptr = state.registers.get(result_start).ok_or_else(|| {
            Box::new(LimboError::InternalError(
                "jit result row start out of range".into(),
            ))
        })? as *const Register;
        state.result_row = Some(Row {
            values: ptr,
            count: result_count,
        });
        Ok(InsnFunctionStepResult::Row)
    }

    /// Drives an active VDBE JIT scan one bounded step forward from `Program::normal_step`.
    pub(crate) fn step_active_jit(
        program: &Program,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> InsnResult {
        let Some(mut active) = state.jit_active.take() else {
            return Ok(InsnFunctionStepResult::Step);
        };
        let result = pump_active_jit(program, state, &mut active, pager);
        match result {
            Ok(PumpOutcome::Continue) => {
                state.jit_active = Some(active);
                Ok(InsnFunctionStepResult::Step)
            }
            Ok(PumpOutcome::YieldRow(row_values)) => {
                let (result_start, result_count) = match active.loop_plan.kind {
                    LoopKind::Project {
                        result_start,
                        result_count,
                        ..
                    } => (result_start, result_count),
                    _ => {
                        save_back_loop_state(state, &active);
                        return Err(Box::new(LimboError::InternalError(
                            "non-projection jit yielded a row".into(),
                        )));
                    }
                };
                // `'io_check` already consumed 1 from `check_countdown`; consume the rest of one
                // loop iteration so `conn.interrupt()` and `query_deadline` fire at the plain
                // loop's cadence while draining buffered rows without double-counting `vm_steps`.
                state.consume_check_countdown(active.loop_plan.loop_insns().saturating_sub(1));
                state.jit_active = Some(active);
                emit_ready_row(state, result_start, result_count, row_values)
            }
            Ok(PumpOutcome::SuspendIo(io)) => {
                state.jit_active = Some(active);
                Ok(state.suspend_on_io(io))
            }
            Ok(PumpOutcome::HandOffToVdbe { target, pending_io }) => {
                save_back_loop_state(state, &active);
                match target {
                    VdbeResume::Head => {
                        let head = u32::try_from(active.loop_plan.head_pc)
                            .map_err(|_| Box::new(LimboError::IntegerOverflow))?;
                        state.record_rows_read(1);
                        state.pc = head;
                    }
                    VdbeResume::Next => {
                        let next = u32::try_from(active.loop_plan.next_pc)
                            .map_err(|_| Box::new(LimboError::IntegerOverflow))?;
                        state.pc = next;
                    }
                    VdbeResume::AfterNext => {
                        let after = active
                            .loop_plan
                            .next_pc
                            .checked_add(1)
                            .and_then(|pc| u32::try_from(pc).ok())
                            .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                        state.pc = after;
                    }
                }
                match pending_io {
                    Some(io) => Ok(state.suspend_on_io(io)),
                    None => Ok(InsnFunctionStepResult::Step),
                }
            }
            Err(err) => {
                save_back_loop_state(state, &active);
                Err(err)
            }
        }
    }

    enum VdbeResume {
        Head,
        Next,
        AfterNext,
    }

    enum PumpOutcome {
        Continue,
        YieldRow(Vec<Value>),
        SuspendIo(IOCompletions),
        HandOffToVdbe {
            target: VdbeResume,
            pending_io: Option<IOCompletions>,
        },
    }

    enum BatchOutcome {
        Continue,
        HandedFusedAggToVdbe,
    }

    fn pump_active_jit(
        program: &Program,
        state: &mut ProgramState,
        active: &mut ActiveVdbeJitScan,
        pager: &Arc<Pager>,
    ) -> Result<PumpOutcome, Box<LimboError>> {
        if let Some(row) = active.ready_rows.pop_front() {
            return Ok(PumpOutcome::YieldRow(row));
        }
        if let Some(err) = active.pending_error.take() {
            return Err(Box::new(err));
        }
        if let Some(io) = active.pending_io.take() {
            return Ok(PumpOutcome::SuspendIo(io));
        }
        match active.phase {
            ScanPhase::BailedAtCurrentCursor => {
                if let LoopKind::FusedAgg { targets } = &active.loop_plan.kind {
                    let finished = active.fused_agg.finish(active.loop_plan.dialect);
                    write_fused_agg_registers(program, state, targets, &finished)?;
                }
                return Ok(PumpOutcome::HandOffToVdbe {
                    target: VdbeResume::Head,
                    pending_io: None,
                });
            }
            ScanPhase::Eof => {
                match &active.loop_plan.kind {
                    LoopKind::FusedAgg { targets } => {
                        let finished = active.fused_agg.finish(active.loop_plan.dialect);
                        write_fused_agg_registers(program, state, targets, &finished)?;
                    }
                    LoopKind::ExprAgg { steps, .. } => {
                        init_empty_expr_agg_registers(program, state, steps)?;
                    }
                    LoopKind::Project { .. } => {}
                }
                return Ok(PumpOutcome::HandOffToVdbe {
                    target: VdbeResume::AfterNext,
                    pending_io: None,
                });
            }
            ScanPhase::AdvancingNextRow | ScanPhase::ReadingCurrentRow => {}
        }

        // Bound each pump call to at most one L1 batch (or one progress-handler interval's worth
        // of rows when a progress handler is installed) so `Program::normal_step` runs
        // `periodic_checks` (interrupt, query timeout, progress handler) between batches.
        let loop_insns = active.loop_plan.loop_insns();
        let progress_ops = program.connection.progress_ops();
        let step_rows = if progress_ops > 0 {
            let rows_u64 = progress_ops
                .saturating_sub(1)
                .checked_div(loop_insns)
                .map_or(1, |q| q.saturating_add(1));
            usize::try_from(rows_u64)
                .unwrap_or(active.batch_rows)
                .clamp(1, active.batch_rows)
        } else {
            active.batch_rows
        };

        if let Some(fb) = active.filter_batch.as_mut() {
            fb.prepare_rows(step_rows)
                .map_err(|e| Box::new(LimboError::InternalError(format!("jit batch: {e:?}"))))?;
        }
        active
            .eval_batch
            .prepare_rows(step_rows)
            .map_err(|e| Box::new(LimboError::InternalError(format!("jit batch: {e:?}"))))?;

        let mut filled = 0usize;
        let mut batch_io: Option<IOCompletions> = None;
        while filled < step_rows {
            if active.phase == ScanPhase::AdvancingNextRow {
                let cursor = state
                    .cursors
                    .get_mut(active.loop_plan.cursor_id)
                    .and_then(Option::as_mut)
                    .ok_or_else(|| {
                        Box::new(LimboError::InternalError("jit cursor missing".into()))
                    })?;
                let step = cursor.as_btree_mut().next_row();
                match step {
                    CursorStep::Row => {
                        state.metrics.btree_next = state.metrics.btree_next.wrapping_add(1);
                        state.metrics.search_count = state.metrics.search_count.wrapping_add(1);
                        state.metrics.fullscan_steps = state
                            .metrics
                            .fullscan_steps
                            .wrapping_add(u64::from(active.loop_plan.fullscan));
                        state.metrics.index_steps = state
                            .metrics
                            .index_steps
                            .wrapping_add(u64::from(active.loop_plan.is_index));
                        active.phase = ScanPhase::ReadingCurrentRow;
                    }
                    CursorStep::Empty => {
                        active.phase = ScanPhase::Eof;
                        break;
                    }
                    CursorStep::IO(io) => {
                        batch_io = Some(io);
                        break;
                    }
                    CursorStep::Error(err) => return Err(err),
                }
            }

            // Read current row's decoded values and rowid directly from cursor (no record clone).
            let cursor_id = active.loop_plan.cursor_id;
            let (values_opt, rowid) = {
                let cursor = state
                    .cursors
                    .get_mut(cursor_id)
                    .and_then(Option::as_mut)
                    .ok_or_else(|| {
                        Box::new(LimboError::InternalError("jit cursor missing".into()))
                    })?;
                let btree = cursor.as_btree_mut();
                let values = match btree.record()? {
                    IOResult::Done(Some(rec)) => Some(rec.get_values_owned()?),
                    IOResult::Done(None) => None,
                    IOResult::IO(io) => {
                        batch_io = Some(io);
                        break;
                    }
                };
                let rowid = match btree.rowid()? {
                    IOResult::Done(id) => id,
                    IOResult::IO(io) => {
                        batch_io = Some(io);
                        break;
                    }
                };
                (values, rowid)
            };

            let Some(values) = values_opt else {
                active.phase = ScanPhase::BailedAtCurrentCursor;
                break;
            };

            let filter_ok = match &active.loop_plan.filter_stage {
                Some(stage) => resolve_stage_row(
                    &stage.inputs,
                    &values,
                    rowid,
                    &state.registers,
                    &state.parameters,
                    &mut active.filter_scratch,
                ),
                None => true,
            };
            let eval_ok = if filter_ok {
                resolve_stage_row(
                    &active.loop_plan.eval_stage.inputs,
                    &values,
                    rowid,
                    &state.registers,
                    &state.parameters,
                    &mut active.eval_scratch,
                )
            } else {
                false
            };
            if !filter_ok || !eval_ok {
                active.phase = ScanPhase::BailedAtCurrentCursor;
                break;
            }

            if let Some(fb) = active.filter_batch.as_mut() {
                write_encoded_row(fb, filled, &active.filter_scratch)?;
            }
            write_encoded_row(&mut active.eval_batch, filled, &active.eval_scratch)?;
            state.record_rows_read(1);
            filled = filled.saturating_add(1);
            active.phase = ScanPhase::AdvancingNextRow;
        }

        if filled > 0 {
            if let Some(fb) = active.filter_batch.as_mut() {
                fb.compact_rows(filled).map_err(|e| {
                    Box::new(LimboError::InternalError(format!("jit compact: {e:?}")))
                })?;
            }
            active
                .eval_batch
                .compact_rows(filled)
                .map_err(|e| Box::new(LimboError::InternalError(format!("jit compact: {e:?}"))))?;
            let batch_steps = u64::try_from(filled)
                .unwrap_or(u64::MAX)
                .saturating_mul(loop_insns);
            state.charge_batched_vm_steps(batch_steps);
            match execute_filled_batch(program, state, active, filled, pager)? {
                BatchOutcome::Continue => {}
                BatchOutcome::HandedFusedAggToVdbe => {
                    let target = match active.phase {
                        ScanPhase::ReadingCurrentRow | ScanPhase::BailedAtCurrentCursor => {
                            VdbeResume::Head
                        }
                        ScanPhase::AdvancingNextRow => VdbeResume::Next,
                        ScanPhase::Eof => VdbeResume::AfterNext,
                    };
                    return Ok(PumpOutcome::HandOffToVdbe {
                        target,
                        pending_io: batch_io,
                    });
                }
            }
            if let Some(io) = batch_io {
                active.pending_io = Some(io);
            }
            return Ok(PumpOutcome::Continue);
        }

        if let Some(io) = batch_io {
            return Ok(PumpOutcome::SuspendIo(io));
        }
        Ok(PumpOutcome::Continue)
    }

    fn execute_filled_batch(
        program: &Program,
        state: &mut ProgramState,
        active: &mut ActiveVdbeJitScan,
        filled: usize,
        _pager: &Arc<Pager>,
    ) -> Result<BatchOutcome, Box<LimboError>> {
        let dialect = active.loop_plan.dialect;
        // Stage 1 (split filter for Postgres short-circuit safety): compact only passing rows.
        let active_rows = if let (Some(f_stage), Some(fb)) = (
            active.loop_plan.filter_stage.as_ref(),
            active.filter_batch.as_mut(),
        ) {
            let mut f_session = ScanSession::with_carry(
                &active.executor,
                &f_stage.plan,
                dialect,
                active.filter_interp_ns,
                active.filter_kernel,
                true,
            );
            f_session.batches_run = active.filter_batches_run;
            let mask = f_session
                .step_batch_slots(fb, &f_stage.out_slots)
                .map_err(|e| Box::new(kernel_error_to_limbo(e, dialect)))?;
            active.filter_interp_ns = f_session.cumulative_interp_ns();
            active.filter_kernel = f_session.compiled_kernel();
            active.filter_batches_run = f_session.batches_run;

            let mut kept = 0usize;
            let mut compacted = Batch::new(&active.loop_plan.eval_stage.plan, filled)
                .map_err(|e| Box::new(LimboError::InternalError(format!("jit compact: {e:?}"))))?;
            for (row, &pred) in mask.iter().enumerate() {
                if truthy(pred) {
                    copy_batch_row(&active.eval_batch, row, &mut compacted, kept)?;
                    kept = kept.saturating_add(1);
                }
            }
            if kept == 0 {
                return Ok(BatchOutcome::Continue);
            }
            compacted
                .compact_rows(kept)
                .map_err(|e| Box::new(LimboError::InternalError(format!("jit compact: {e:?}"))))?;
            active.eval_batch = compacted;
            kept
        } else {
            filled
        };

        // Stage 2: run eval_stage.
        let mut e_session = ScanSession::with_carry(
            &active.executor,
            &active.loop_plan.eval_stage.plan,
            dialect,
            active.eval_interp_ns,
            active.eval_kernel,
            true,
        );
        e_session.batches_run = active.eval_batches_run;
        e_session.agg = active.fused_agg;

        match &active.loop_plan.kind {
            LoopKind::FusedAgg { targets } => {
                let run_res = e_session.step_batch_agg(&mut active.eval_batch);
                active.eval_interp_ns = e_session.cumulative_interp_ns();
                active.eval_kernel = e_session.compiled_kernel();
                active.eval_batches_run = e_session.batches_run;
                match run_res {
                    Ok(()) => {
                        active.fused_agg = e_session.agg;
                        Ok(BatchOutcome::Continue)
                    }
                    Err(KernelError::IntegerOverflow) if dialect == Dialect::Sqlite => {
                        // Preserve exact SQLite SUM overflow semantics (including `[i64::MAX, 1, 0.5]`
                        // promoting to float if a later row is REAL, or raising IntegerOverflow at
                        // AggFinal if all rows were integers): flush prior `fused_agg` into VDBE
                        // registers, replay this batch's rows through VDBE `op_agg_step_slow`, and
                        // immediately deactivate JIT so VDBE processes every remaining row.
                        let finished = active.fused_agg.finish(dialect);
                        write_fused_agg_registers(program, state, targets, &finished)?;
                        let plan = &active.loop_plan.eval_stage.plan;
                        let Some(agg_where) = plan.agg else {
                            return Err(Box::new(LimboError::IntegerOverflow));
                        };
                        let mut regs = Vec::new();
                        for row in 0..active_rows {
                            let mut dummy_agg = AggState::default();
                            eval_tier0_row(
                                plan,
                                &active.eval_batch,
                                row,
                                dialect,
                                &mut dummy_agg,
                                &mut regs,
                            )
                            .map_err(|e| Box::new(kernel_error_to_limbo(e, dialect)))?;
                            let pred = regs.get(usize::from(agg_where.pred)).copied().ok_or_else(
                                || {
                                    Box::new(LimboError::InternalError(
                                        "jit fused agg predicate slot out of range".into(),
                                    ))
                                },
                            )?;
                            if !truthy(pred) {
                                continue;
                            }
                            let val = cell_to_value(
                                regs.get(usize::from(agg_where.val))
                                    .copied()
                                    .ok_or_else(|| {
                                        Box::new(LimboError::InternalError(
                                            "jit fused agg value slot out of range".into(),
                                        ))
                                    })?,
                            );
                            for target in targets {
                                let Some((Insn::AggStep { data }, _)) =
                                    program.insns.get(target.agg_pc)
                                else {
                                    return Err(Box::new(LimboError::InternalError(
                                        "jit fused agg target pc is not AggStep".into(),
                                    )));
                                };
                                if !matches!(
                                    target.kind,
                                    AggTargetKind::CountStar | AggTargetKind::CountInvariant(_)
                                ) {
                                    let col_reg =
                                        state.registers.get_mut(data.col).ok_or_else(|| {
                                            Box::new(LimboError::InternalError(
                                                "jit agg input register out of range".into(),
                                            ))
                                        })?;
                                    *col_reg = Register::Value(val.clone());
                                } else if state.registers.get(data.col).is_none() {
                                    return Err(Box::new(LimboError::InternalError(
                                        "jit agg input register out of range".into(),
                                    )));
                                }
                                step_vdbe_agg_slow(program, state, data)?;
                            }
                        }
                        Ok(BatchOutcome::HandedFusedAggToVdbe)
                    }
                    Err(kerr) => Err(Box::new(kernel_error_to_limbo(kerr, dialect))),
                }
            }
            LoopKind::ExprAgg {
                pred_out_idx,
                steps,
            } => {
                let run_res = e_session.step_batch_slots(
                    &mut active.eval_batch,
                    &active.loop_plan.eval_stage.out_slots,
                );
                active.eval_interp_ns = e_session.cumulative_interp_ns();
                active.eval_kernel = e_session.compiled_kernel();
                active.eval_batches_run = e_session.batches_run;
                let cells = run_res.map_err(|e| Box::new(kernel_error_to_limbo(e, dialect)))?;
                let stride = active.loop_plan.eval_stage.out_slots.len();
                for row in 0..active_rows {
                    let base = row
                        .checked_mul(stride)
                        .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                    if let Some(pidx) = *pred_out_idx {
                        let idx = base
                            .checked_add(pidx)
                            .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                        let p = cells.get(idx).copied().ok_or_else(|| {
                            Box::new(LimboError::InternalError(
                                "jit expr agg predicate output out of range".into(),
                            ))
                        })?;
                        if !truthy(p) {
                            continue;
                        }
                    }
                    for &(agg_pc, arg_idx) in steps {
                        let Some((Insn::AggStep { data }, _)) = program.insns.get(agg_pc) else {
                            return Err(Box::new(LimboError::InternalError(
                                "jit expr agg target pc is not AggStep".into(),
                            )));
                        };
                        let val = match arg_idx {
                            Some(aidx) => {
                                let idx = base
                                    .checked_add(aidx)
                                    .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                                Some(cell_to_value(cells.get(idx).copied().ok_or_else(|| {
                                    Box::new(LimboError::InternalError(
                                        "jit expr agg argument output out of range".into(),
                                    ))
                                })?))
                            }
                            None => None,
                        };
                        let num = match val.as_ref() {
                            Some(Value::Numeric(n)) => Some(*n),
                            _ => None,
                        };
                        let acc_reg = state.registers.get_mut(data.acc_reg).ok_or_else(|| {
                            Box::new(LimboError::InternalError("jit agg reg out of range".into()))
                        })?;
                        if !agg_step_fast(data, num, acc_reg) {
                            if let Some(arg_val) = val {
                                let col_reg =
                                    state.registers.get_mut(data.col).ok_or_else(|| {
                                        Box::new(LimboError::InternalError(
                                            "jit agg input register out of range".into(),
                                        ))
                                    })?;
                                *col_reg = Register::Value(arg_val);
                            } else if state.registers.get(data.col).is_none() {
                                return Err(Box::new(LimboError::InternalError(
                                    "jit agg input register out of range".into(),
                                )));
                            }
                            step_vdbe_agg_slow(program, state, data)?;
                        }
                    }
                }
                Ok(BatchOutcome::Continue)
            }
            LoopKind::Project {
                pred_out_idx,
                outputs,
                ..
            } => {
                let out_slots = &active.loop_plan.eval_stage.out_slots;
                let run_res = e_session.step_batch_slots(&mut active.eval_batch, out_slots);
                active.eval_interp_ns = e_session.cumulative_interp_ns();
                active.eval_kernel = e_session.compiled_kernel();
                active.eval_batches_run = e_session.batches_run;
                match run_res {
                    Ok(cells) => {
                        let stride = out_slots.len();
                        for row in 0..active_rows {
                            let base = row
                                .checked_mul(stride)
                                .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                            if let Some(pidx) = *pred_out_idx {
                                let idx = base
                                    .checked_add(pidx)
                                    .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                                let p = cells.get(idx).copied().ok_or_else(|| {
                                    Box::new(LimboError::InternalError(
                                        "jit project predicate output out of range".into(),
                                    ))
                                })?;
                                if !truthy(p) {
                                    continue;
                                }
                            }
                            let mut out_row = Vec::new();
                            out_row
                                .try_reserve_exact(outputs.len())
                                .map_err(|_| Box::new(LimboError::OutOfMemory))?;
                            for item in outputs {
                                let v = match *item {
                                    ProjectOutput::Slot(idx) => {
                                        let cell_idx = base
                                            .checked_add(idx)
                                            .ok_or_else(|| Box::new(LimboError::IntegerOverflow))?;
                                        cell_to_value(cells.get(cell_idx).copied().ok_or_else(
                                            || {
                                                Box::new(LimboError::InternalError(
                                                    "jit project output cell out of range".into(),
                                                ))
                                            },
                                        )?)
                                    }
                                    ProjectOutput::ConstNull => Value::Null,
                                    ProjectOutput::ConstInt(i) => Value::from_i64(i),
                                    ProjectOutput::ConstReal(f) => Value::from_f64(f),
                                };
                                out_row.push(v);
                            }
                            active.ready_rows.push_back(out_row);
                        }
                        Ok(BatchOutcome::Continue)
                    }
                    Err(_) => {
                        // Streaming row-before-error fidelity: evaluate row-by-row on Tier 0 so
                        // every valid row before the faulting row is yielded before the error!
                        let plan = &active.loop_plan.eval_stage.plan;
                        let mut regs = Vec::new();
                        let mut dummy_agg = AggState::default();
                        for row in 0..active_rows {
                            match eval_tier0_row(
                                plan,
                                &active.eval_batch,
                                row,
                                dialect,
                                &mut dummy_agg,
                                &mut regs,
                            ) {
                                Ok(()) => {
                                    if let Some(pidx) = *pred_out_idx {
                                        let slot =
                                            out_slots.get(pidx).copied().ok_or_else(|| {
                                                Box::new(LimboError::InternalError(
                                                    "jit project predicate slot out of range"
                                                        .into(),
                                                ))
                                            })?;
                                        let p = regs.get(slot).copied().ok_or_else(|| {
                                            Box::new(LimboError::InternalError(
                                                "jit project predicate reg out of range".into(),
                                            ))
                                        })?;
                                        if !truthy(p) {
                                            continue;
                                        }
                                    }
                                    let mut out_row = Vec::new();
                                    out_row
                                        .try_reserve_exact(outputs.len())
                                        .map_err(|_| Box::new(LimboError::OutOfMemory))?;
                                    for item in outputs {
                                        let v = match *item {
                                            ProjectOutput::Slot(idx) => {
                                                let slot = out_slots.get(idx).copied().ok_or_else(
                                                    || {
                                                        Box::new(LimboError::InternalError(
                                                            "jit project output slot out of range"
                                                                .into(),
                                                        ))
                                                    },
                                                )?;
                                                cell_to_value(regs.get(slot).copied().ok_or_else(
                                                    || {
                                                        Box::new(LimboError::InternalError(
                                                            "jit project output reg out of range"
                                                                .into(),
                                                        ))
                                                    },
                                                )?)
                                            }
                                            ProjectOutput::ConstNull => Value::Null,
                                            ProjectOutput::ConstInt(i) => Value::from_i64(i),
                                            ProjectOutput::ConstReal(f) => Value::from_f64(f),
                                        };
                                        out_row.push(v);
                                    }
                                    active.ready_rows.push_back(out_row);
                                }
                                Err(kerr) => {
                                    active.pending_error =
                                        Some(kernel_error_to_limbo(kerr, dialect));
                                    break;
                                }
                            }
                        }
                        Ok(BatchOutcome::Continue)
                    }
                }
            }
        }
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

    /// Do: check `exact_i64_to_f64` at every IEEE-754 binary64 precision boundary (`0`, `±2^53`,
    /// `±(2^53 + 1)`, `±(2^53 + 2)`, `2^63 - 1024`, `2^63 - 1023`, `i64::MAX`, `i64::MIN`,
    /// `i64::MIN + 1`) against independent `integral_to_i128` round-trip verification.
    /// Expect: `Some(f)` iff `integral_to_i128(i as f64) == Some(i128::from(i))`.
    /// Serves: `CLAUDE.md` §4/§6, `T-T1.3.2`.
    #[test]
    fn exact_i64_to_f64_matches_binary64_roundtrip_boundaries() {
        const TWO_POW_53: i64 = 1i64 << 53;
        let cases: &[(i64, bool)] = &[
            (0, true),
            (1, true),
            (-1, true),
            (TWO_POW_53 - 2, true),
            (TWO_POW_53 - 1, true),
            (TWO_POW_53, true),
            (TWO_POW_53 + 1, false),
            (TWO_POW_53 + 2, true),
            (TWO_POW_53 + 3, false),
            (-(TWO_POW_53 - 2), true),
            (-(TWO_POW_53 - 1), true),
            (-TWO_POW_53, true),
            (-(TWO_POW_53 + 1), false),
            (-(TWO_POW_53 + 2), true),
            (-(TWO_POW_53 + 3), false),
            (i64::MAX - 1024, false),
            (i64::MAX - 1023, true), // (2^53 - 1) * 2^10 = largest exact i64 in f64
            (i64::MAX - 1022, false),
            (i64::MAX - 1, false),
            (i64::MAX, false),
            (i64::MIN, true),        // -2^63 is exact in f64
            (i64::MIN + 1, false),   // -(2^63 - 1)
            (i64::MIN + 512, false), // -(2^54 - 1) * 2^9
            (i64::MIN + 1023, false),
            (i64::MIN + 1024, true), // -(2^53 - 1) * 2^10 is exact in f64
            (i64::MIN + 2048, true), // -(2^52 - 1) * 2^11 is exact in f64
        ];
        for &(i, want_exact) in cases {
            let roundtrips = integral_to_i128(i as f64) == Some(i128::from(i));
            assert_eq!(roundtrips, want_exact, "oracle sanity check for {i}");
            match exact_i64_to_f64(i) {
                Some(f) => {
                    assert!(want_exact, "expected None for inexact {i}, got {f}");
                    assert_eq!(integral_to_i128(f), Some(i128::from(i)));
                }
                None => {
                    assert!(!want_exact, "expected Some for exact {i}, got None");
                }
            }
        }
    }

    fn executor_of(slots: usize) -> Executor {
        let slot_bytes = match Executor::new(1, ExecPolicy::Os).arena_error() {
            Some(CodeArenaError::BudgetTooSmall { slot_bytes, .. }) => slot_bytes,
            other => panic!("a 1-byte budget gave {other:?}"),
        };
        Executor::new(slots * slot_bytes, ExecPolicy::Os)
    }

    #[cfg(any(
        target_arch = "aarch64",
        all(
            target_arch = "x86_64",
            any(target_os = "linux", target_os = "windows")
        )
    ))]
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
        #[cfg(any(
            target_arch = "aarch64",
            all(
                target_arch = "x86_64",
                any(target_os = "linux", target_os = "windows")
            )
        ))]
        {
            let plan = KernelPlan::new(&[ColumnType::Int], vec![Op::Imm(7)], None).unwrap();
            let kernel = executor.compile(&plan).unwrap();
            imm_kernel_runs(&executor, &plan, &kernel);
        }
    }

    /// A stitch that panics mid-write gives the thread back its execute view of the arena: a
    /// kernel stitched before it runs on the same thread right after, with no stitch between.
    #[cfg(any(
        target_arch = "aarch64",
        all(
            target_arch = "x86_64",
            any(target_os = "linux", target_os = "windows")
        )
    ))]
    #[test]
    fn a_panicking_stitch_restores_the_threads_execute_view() {
        let executor = executor_of(2);
        let plan = KernelPlan::new(&[ColumnType::Int], vec![Op::Imm(7)], None).unwrap();
        let kernel = executor.compile(&plan).unwrap();
        panic_mid_stitch(&executor);
        imm_kernel_runs(&executor, &plan, &kernel);
    }

    /// Do: verify all 33 PostgreSQL `int4*`, `int8*`, and `float8*` catalog OIDs resolve through
    /// `pg_proc_op_by_oid`, and `Isa::native()` matches the verified host target matrix.
    /// Expect: every catalog OID maps to the exact expected `PgProcOp` variant.
    /// Serves: `T-T1.3.2`, `CLAUDE.md` §6.
    #[test]
    fn pg_proc_catalog_oids_and_native_isa_match_spec() {
        let expected: &[(u32, PgProcOp)] = &[
            (65, PgProcOp::Int4Cmp(CmpOp::Eq)),
            (66, PgProcOp::Int4Cmp(CmpOp::Lt)),
            (141, PgProcOp::Int4Arith(ArithOp::Mul)),
            (144, PgProcOp::Int4Cmp(CmpOp::Ne)),
            (147, PgProcOp::Int4Cmp(CmpOp::Gt)),
            (149, PgProcOp::Int4Cmp(CmpOp::Le)),
            (150, PgProcOp::Int4Cmp(CmpOp::Ge)),
            (154, PgProcOp::Int4Arith(ArithOp::Div)),
            (177, PgProcOp::Int4Arith(ArithOp::Add)),
            (181, PgProcOp::Int4Arith(ArithOp::Sub)),
            (212, PgProcOp::Int4Neg),
            (462, PgProcOp::Int8Neg),
            (463, PgProcOp::Int8Arith(ArithOp::Add)),
            (464, PgProcOp::Int8Arith(ArithOp::Sub)),
            (465, PgProcOp::Int8Arith(ArithOp::Mul)),
            (466, PgProcOp::Int8Arith(ArithOp::Div)),
            (467, PgProcOp::Int8Cmp(CmpOp::Eq)),
            (468, PgProcOp::Int8Cmp(CmpOp::Ne)),
            (469, PgProcOp::Int8Cmp(CmpOp::Lt)),
            (470, PgProcOp::Int8Cmp(CmpOp::Gt)),
            (471, PgProcOp::Int8Cmp(CmpOp::Le)),
            (472, PgProcOp::Int8Cmp(CmpOp::Ge)),
            (216, PgProcOp::Float8Arith(ArithOp::Mul)),
            (217, PgProcOp::Float8Arith(ArithOp::Div)),
            (218, PgProcOp::Float8Arith(ArithOp::Add)),
            (219, PgProcOp::Float8Arith(ArithOp::Sub)),
            (220, PgProcOp::Float8Neg),
            (293, PgProcOp::Float8Cmp(CmpOp::Eq)),
            (294, PgProcOp::Float8Cmp(CmpOp::Ne)),
            (295, PgProcOp::Float8Cmp(CmpOp::Lt)),
            (296, PgProcOp::Float8Cmp(CmpOp::Le)),
            (297, PgProcOp::Float8Cmp(CmpOp::Gt)),
            (298, PgProcOp::Float8Cmp(CmpOp::Ge)),
        ];
        for &(oid, want) in expected {
            assert_eq!(pg_proc_op_by_oid(oid), Some(want), "oid {oid}");
        }
        assert_eq!(pg_proc_op_by_oid(0), None);
        #[cfg(target_arch = "aarch64")]
        assert_eq!(Isa::native(), Some(Isa::Aarch64));
        #[cfg(all(
            target_arch = "x86_64",
            any(target_os = "linux", target_os = "windows")
        ))]
        assert_eq!(Isa::native(), Some(Isa::X86_64));
        #[cfg(all(
            target_arch = "x86_64",
            not(any(target_os = "linux", target_os = "windows"))
        ))]
        assert_eq!(Isa::native(), None);
    }
}
