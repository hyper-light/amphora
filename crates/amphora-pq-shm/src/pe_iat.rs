//! Pure, `unsafe`-free PE32+ (64-bit Windows x86_64 & aarch64) Import Address Table (IAT) and
//! Export Directory parser.
//!
//! Layout constants follow the Microsoft PE/COFF Specification (rev. 11+):
//! - `IMAGE_DOS_HEADER`: `e_magic = 0x5A4D` (`"MZ"`), `e_lfanew` at `0x3C`.
//! - `IMAGE_NT_HEADERS64`: `Signature = 0x0000_4550` (`"PE\0\0"`), 20-byte `IMAGE_FILE_HEADER`,
//!   `IMAGE_OPTIONAL_HEADER64` with `Magic = 0x020B` (PE32+), `SizeOfImage` at `+56`,
//!   `NumberOfRvaAndSizes` at `+108`, `DataDirectory[0]` (Export) at `+112`,
//!   `DataDirectory[1]` (Import) at `+120`.
//! - `IMAGE_IMPORT_DESCRIPTOR`: 20 bytes (`OriginalFirstThunk`, `TimeDateStamp`, `ForwarderChain`,
//!   `Name`, `FirstThunk`).
//! - `IMAGE_THUNK_DATA64`: 8 bytes; bit 63 (`IMAGE_ORDINAL_FLAG64`) marks an ordinal import.

/// PE/COFF format constants (Microsoft PE/COFF specification).
pub const IMAGE_DOS_SIGNATURE: u16 = 0x5A4D;
pub const IMAGE_NT_SIGNATURE: u32 = 0x0000_4550;
pub const IMAGE_NT_OPTIONAL_HDR64_MAGIC: u16 = 0x020B;
pub const IMAGE_ORDINAL_FLAG64: u64 = 1u64 << 63;

const DOS_LFANEW_OFFSET: usize = 0x3C;
const FILE_HEADER_BYTES: usize = 20;
const OPT_SIZE_OF_IMAGE_OFFSET: usize = 56;
const OPT_NUM_RVA_OFFSET: usize = 108;
const OPT_DATA_DIR_OFFSET: usize = 112;
const DATA_DIR_ENTRY_BYTES: usize = 8;
const DATA_DIR_EXPORT_IDX: usize = 0;
const DATA_DIR_IMPORT_IDX: usize = 1;
const IMPORT_DESC_BYTES: usize = 20;
const THUNK64_BYTES: usize = 8;
const EXPORT_DIR_BYTES: usize = 40;

/// Maximum ASCII symbol/DLL name length scanned from a PE image (matches `MAX_PATH` / PE limits).
const MAX_PE_NAME_BYTES: usize = 260;

/// Typed errors returned when validating a PE32+ image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeError {
    Truncated,
    BadDosMagic,
    BadNtSignature,
    NotPe64,
    InvalidRva,
}

/// Canonical Win32 / Winsock2 import target recognized by the Windows IAT hook engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HookTarget {
    Connect,
    WsaConnect,
    CloseSocket,
    Recv,
    RecvFrom,
    WsaRecv,
    Send,
    SendTo,
    WsaSend,
    Select,
    WsaPoll,
    IoctlSocket,
    GetSockOpt,
    SetSockOpt,
    GetSockName,
    GetPeerName,
    Shutdown,
    WsaEventSelect,
    WsaEnumNetworkEvents,
    WsaWaitForMultipleEvents,
    LoadLibraryA,
    LoadLibraryW,
    LoadLibraryExA,
    LoadLibraryExW,
}

impl HookTarget {
    /// Canonical Win32 export symbol name for `GetProcAddress`.
    #[must_use]
    pub const fn export_name(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::WsaConnect => "WSAConnect",
            Self::CloseSocket => "closesocket",
            Self::Recv => "recv",
            Self::RecvFrom => "recvfrom",
            Self::WsaRecv => "WSARecv",
            Self::Send => "send",
            Self::SendTo => "sendto",
            Self::WsaSend => "WSASend",
            Self::Select => "select",
            Self::WsaPoll => "WSAPoll",
            Self::IoctlSocket => "ioctlsocket",
            Self::GetSockOpt => "getsockopt",
            Self::SetSockOpt => "setsockopt",
            Self::GetSockName => "getsockname",
            Self::GetPeerName => "getpeername",
            Self::Shutdown => "shutdown",
            Self::WsaEventSelect => "WSAEventSelect",
            Self::WsaEnumNetworkEvents => "WSAEnumNetworkEvents",
            Self::WsaWaitForMultipleEvents => "WSAWaitForMultipleEvents",
            Self::LoadLibraryA => "LoadLibraryA",
            Self::LoadLibraryW => "LoadLibraryW",
            Self::LoadLibraryExA => "LoadLibraryExA",
            Self::LoadLibraryExW => "LoadLibraryExW",
        }
    }

    /// True if this hook targets `WS2_32.dll` / `WSOCK32.dll` rather than `KERNEL32.dll`.
    #[must_use]
    pub const fn is_winsock(self) -> bool {
        !matches!(
            self,
            Self::LoadLibraryA | Self::LoadLibraryW | Self::LoadLibraryExA | Self::LoadLibraryExW
        )
    }

    /// All Winsock2 hook targets (for runtime pointer matching when `OriginalFirstThunk == 0`).
    pub const ALL_WINSOCK: &'static [Self] = &[
        Self::Connect,
        Self::WsaConnect,
        Self::CloseSocket,
        Self::Recv,
        Self::RecvFrom,
        Self::WsaRecv,
        Self::Send,
        Self::SendTo,
        Self::WsaSend,
        Self::Select,
        Self::WsaPoll,
        Self::IoctlSocket,
        Self::GetSockOpt,
        Self::SetSockOpt,
        Self::GetSockName,
        Self::GetPeerName,
        Self::Shutdown,
        Self::WsaEventSelect,
        Self::WsaEnumNetworkEvents,
        Self::WsaWaitForMultipleEvents,
    ];

    /// All `LoadLibrary*` hook targets.
    pub const ALL_LOAD_LIBRARY: &'static [Self] = &[
        Self::LoadLibraryA,
        Self::LoadLibraryW,
        Self::LoadLibraryExA,
        Self::LoadLibraryExW,
    ];
}

/// DLL category recognized during IAT scanning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportDllKind {
    Winsock,
    KernelLoader,
}

/// One discovered IAT slot ready to be patched in memory at `module_base + iat_rva`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IatSlotPatch {
    pub iat_rva: usize,
    pub target: HookTarget,
}

/// One IAT slot belonging to a relevant DLL whose `OriginalFirstThunk` was absent (`0`) and must
/// be matched at runtime by comparing its live pointer against `GetProcAddress`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoundIatRange {
    pub dll: ImportDllKind,
    pub first_thunk_rva: usize,
    pub max_slots: usize,
}

/// Output of scanning one PE32+ module's Import Directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeImportScan {
    pub patches: Vec<IatSlotPatch>,
    pub bound_ranges: Vec<BoundIatRange>,
}

/// Maps a verified Microsoft `WS2_32.dll` / `WSOCK32.dll` 1-based BSD ordinal (fixed across all
/// Windows versions: `accept@1 .. socket@23`) to its canonical [`HookTarget`].
#[must_use]
pub const fn winsock_target_from_ordinal(ordinal: u16) -> Option<HookTarget> {
    match ordinal {
        3 => Some(HookTarget::CloseSocket),
        4 => Some(HookTarget::Connect),
        5 => Some(HookTarget::GetPeerName),
        6 => Some(HookTarget::GetSockName),
        7 => Some(HookTarget::GetSockOpt),
        12 => Some(HookTarget::IoctlSocket),
        16 => Some(HookTarget::Recv),
        17 => Some(HookTarget::RecvFrom),
        18 => Some(HookTarget::Select),
        19 => Some(HookTarget::Send),
        20 => Some(HookTarget::SendTo),
        21 => Some(HookTarget::SetSockOpt),
        22 => Some(HookTarget::Shutdown),
        _ => None,
    }
}

/// Maps an ASCII import name under `dll` to its canonical [`HookTarget`].
#[must_use]
pub fn hook_target_from_name(dll: ImportDllKind, name: &str) -> Option<HookTarget> {
    match dll {
        ImportDllKind::Winsock => match name {
            "connect" => Some(HookTarget::Connect),
            "WSAConnect" => Some(HookTarget::WsaConnect),
            "closesocket" => Some(HookTarget::CloseSocket),
            "recv" => Some(HookTarget::Recv),
            "recvfrom" => Some(HookTarget::RecvFrom),
            "WSARecv" => Some(HookTarget::WsaRecv),
            "send" => Some(HookTarget::Send),
            "sendto" => Some(HookTarget::SendTo),
            "WSASend" => Some(HookTarget::WsaSend),
            "select" => Some(HookTarget::Select),
            "WSAPoll" => Some(HookTarget::WsaPoll),
            "ioctlsocket" => Some(HookTarget::IoctlSocket),
            "getsockopt" => Some(HookTarget::GetSockOpt),
            "setsockopt" => Some(HookTarget::SetSockOpt),
            "getsockname" => Some(HookTarget::GetSockName),
            "getpeername" => Some(HookTarget::GetPeerName),
            "shutdown" => Some(HookTarget::Shutdown),
            "WSAEventSelect" => Some(HookTarget::WsaEventSelect),
            "WSAEnumNetworkEvents" => Some(HookTarget::WsaEnumNetworkEvents),
            "WSAWaitForMultipleEvents" => Some(HookTarget::WsaWaitForMultipleEvents),
            _ => None,
        },
        ImportDllKind::KernelLoader => match name {
            "LoadLibraryA" => Some(HookTarget::LoadLibraryA),
            "LoadLibraryW" => Some(HookTarget::LoadLibraryW),
            "LoadLibraryExA" => Some(HookTarget::LoadLibraryExA),
            "LoadLibraryExW" => Some(HookTarget::LoadLibraryExW),
            _ => None,
        },
    }
}

/// Classifies an imported DLL name case-insensitively.
#[must_use]
pub fn classify_import_dll(dll_name: &str) -> Option<ImportDllKind> {
    let lower = dll_name.to_ascii_lowercase();
    if lower == "ws2_32.dll" || lower == "wsock32.dll" {
        return Some(ImportDllKind::Winsock);
    }
    if lower == "kernel32.dll"
        || lower == "kernelbase.dll"
        || lower.starts_with("api-ms-win-core-libraryloader-")
    {
        return Some(ImportDllKind::KernelLoader);
    }
    None
}

fn read_u16(image: &[u8], off: usize) -> Result<u16, PeError> {
    let end = off.checked_add(2).ok_or(PeError::InvalidRva)?;
    let bytes: [u8; 2] = image
        .get(off..end)
        .and_then(|s| s.try_into().ok())
        .ok_or(PeError::Truncated)?;
    Ok(u16::from_le_bytes(bytes))
}

fn read_u32(image: &[u8], off: usize) -> Result<u32, PeError> {
    let end = off.checked_add(4).ok_or(PeError::InvalidRva)?;
    let bytes: [u8; 4] = image
        .get(off..end)
        .and_then(|s| s.try_into().ok())
        .ok_or(PeError::Truncated)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(image: &[u8], off: usize) -> Result<u64, PeError> {
    let end = off.checked_add(8).ok_or(PeError::InvalidRva)?;
    let bytes: [u8; 8] = image
        .get(off..end)
        .and_then(|s| s.try_into().ok())
        .ok_or(PeError::Truncated)?;
    Ok(u64::from_le_bytes(bytes))
}

fn read_cstr(image: &[u8], rva: usize) -> Result<&str, PeError> {
    let tail = image.get(rva..).ok_or(PeError::InvalidRva)?;
    let limit = tail.len().min(MAX_PE_NAME_BYTES);
    let window = tail.get(..limit).ok_or(PeError::InvalidRva)?;
    let nul = window
        .iter()
        .position(|&b| b == 0)
        .ok_or(PeError::Truncated)?;
    let slice = window.get(..nul).ok_or(PeError::InvalidRva)?;
    std::str::from_utf8(slice).map_err(|_| PeError::InvalidRva)
}

struct Pe64Header {
    opt_off: usize,
    size_of_image: usize,
    num_dirs: usize,
}

fn parse_pe64_header(image: &[u8]) -> Result<Pe64Header, PeError> {
    if read_u16(image, 0)? != IMAGE_DOS_SIGNATURE {
        return Err(PeError::BadDosMagic);
    }
    let lfanew =
        usize::try_from(read_u32(image, DOS_LFANEW_OFFSET)?).map_err(|_| PeError::InvalidRva)?;
    if read_u32(image, lfanew)? != IMAGE_NT_SIGNATURE {
        return Err(PeError::BadNtSignature);
    }
    let opt_off = lfanew
        .checked_add(4)
        .and_then(|n| n.checked_add(FILE_HEADER_BYTES))
        .ok_or(PeError::InvalidRva)?;
    if read_u16(image, opt_off)? != IMAGE_NT_OPTIONAL_HDR64_MAGIC {
        return Err(PeError::NotPe64);
    }
    let size_of_image = usize::try_from(read_u32(
        image,
        opt_off
            .checked_add(OPT_SIZE_OF_IMAGE_OFFSET)
            .ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;
    let num_dirs = usize::try_from(read_u32(
        image,
        opt_off
            .checked_add(OPT_NUM_RVA_OFFSET)
            .ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;
    Ok(Pe64Header {
        opt_off,
        size_of_image,
        num_dirs,
    })
}

fn read_data_dir(
    image: &[u8],
    hdr: &Pe64Header,
    index: usize,
) -> Result<Option<(usize, usize)>, PeError> {
    if index >= hdr.num_dirs {
        return Ok(None);
    }
    let dir_off = hdr
        .opt_off
        .checked_add(OPT_DATA_DIR_OFFSET)
        .and_then(|n| n.checked_add(index.checked_mul(DATA_DIR_ENTRY_BYTES)?))
        .ok_or(PeError::InvalidRva)?;
    let rva = usize::try_from(read_u32(image, dir_off)?).map_err(|_| PeError::InvalidRva)?;
    let size = usize::try_from(read_u32(
        image,
        dir_off.checked_add(4).ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;
    if rva == 0 {
        return Ok(None);
    }
    Ok(Some((rva, size)))
}

/// Extracts `SizeOfImage` from the initial PE32+ header bytes (minimum `4096` bytes mapped at base).
pub fn parse_pe64_image_size(header_bytes: &[u8]) -> Result<usize, PeError> {
    let hdr = parse_pe64_header(header_bytes)?;
    if hdr.size_of_image == 0 {
        return Err(PeError::Truncated);
    }
    Ok(hdr.size_of_image)
}

/// Scans a loaded PE32+ image's `IMAGE_DIRECTORY_ENTRY_IMPORT` for hookable Winsock2 and
/// `LoadLibrary*` IAT slots, matching both name-imported and ordinal-imported thunks.
///
/// An optional `ordinal_lookup` callback resolves live export ordinals (e.g. from `ws2_32.dll`'s
/// export directory), falling back to the verified static Winsock2 ordinal table.
pub fn scan_pe64_imports<'a>(
    image: &[u8],
    mut ordinal_lookup: impl FnMut(u16) -> Option<&'a str>,
) -> Result<PeImportScan, PeError> {
    let hdr = parse_pe64_header(image)?;
    let Some((import_rva, _import_size)) = read_data_dir(image, &hdr, DATA_DIR_IMPORT_IDX)? else {
        return Ok(PeImportScan {
            patches: Vec::new(),
            bound_ranges: Vec::new(),
        });
    };

    let bound_len = image.len().min(hdr.size_of_image);
    let max_descs = bound_len.saturating_sub(import_rva) / IMPORT_DESC_BYTES;
    let mut patches = Vec::new();
    let mut bound_ranges = Vec::new();

    for desc_idx in 0..max_descs {
        let desc_off = import_rva
            .checked_add(
                desc_idx
                    .checked_mul(IMPORT_DESC_BYTES)
                    .ok_or(PeError::InvalidRva)?,
            )
            .ok_or(PeError::InvalidRva)?;
        let orig_first_thunk =
            usize::try_from(read_u32(image, desc_off)?).map_err(|_| PeError::InvalidRva)?;
        let name_rva = usize::try_from(read_u32(
            image,
            desc_off.checked_add(12).ok_or(PeError::InvalidRva)?,
        )?)
        .map_err(|_| PeError::InvalidRva)?;
        let first_thunk = usize::try_from(read_u32(
            image,
            desc_off.checked_add(16).ok_or(PeError::InvalidRva)?,
        )?)
        .map_err(|_| PeError::InvalidRva)?;

        if orig_first_thunk == 0 && name_rva == 0 && first_thunk == 0 {
            break;
        }
        if name_rva == 0 || first_thunk == 0 || first_thunk >= bound_len {
            continue;
        }
        let Ok(dll_name) = read_cstr(image, name_rva) else {
            continue;
        };
        let Some(dll_kind) = classify_import_dll(dll_name) else {
            continue;
        };

        let max_thunks = bound_len.saturating_sub(first_thunk) / THUNK64_BYTES;
        if orig_first_thunk == 0 {
            bound_ranges.push(BoundIatRange {
                dll: dll_kind,
                first_thunk_rva: first_thunk,
                max_slots: max_thunks,
            });
            continue;
        }

        let max_int = bound_len.saturating_sub(orig_first_thunk) / THUNK64_BYTES;
        let limit = max_thunks.min(max_int);
        for slot_idx in 0..limit {
            let slot_off = slot_idx
                .checked_mul(THUNK64_BYTES)
                .ok_or(PeError::InvalidRva)?;
            let int_rva = orig_first_thunk
                .checked_add(slot_off)
                .ok_or(PeError::InvalidRva)?;
            let iat_rva = first_thunk
                .checked_add(slot_off)
                .ok_or(PeError::InvalidRva)?;
            let thunk = read_u64(image, int_rva)?;
            if thunk == 0 {
                break;
            }
            let target = if (thunk & IMAGE_ORDINAL_FLAG64) != 0 {
                let ord = u16::try_from(thunk & 0xFFFF).unwrap_or(0);
                match dll_kind {
                    ImportDllKind::Winsock => ordinal_lookup(ord)
                        .and_then(|name| hook_target_from_name(ImportDllKind::Winsock, name))
                        .or_else(|| winsock_target_from_ordinal(ord)),
                    ImportDllKind::KernelLoader => None,
                }
            } else {
                let Ok(name_entry_rva) = usize::try_from(thunk) else {
                    continue;
                };
                // `IMAGE_IMPORT_BY_NAME` layout: `[Hint: u16][Name: NUL-terminated ASCII]`.
                let Some(sym_rva) = name_entry_rva.checked_add(2) else {
                    continue;
                };
                let Ok(sym_name) = read_cstr(image, sym_rva) else {
                    continue;
                };
                hook_target_from_name(dll_kind, sym_name)
            };
            if let Some(target) = target {
                patches.push(IatSlotPatch { iat_rva, target });
            }
        }
    }

    Ok(PeImportScan {
        patches,
        bound_ranges,
    })
}

/// Resolves an export ordinal inside a PE32+ DLL image's `IMAGE_DIRECTORY_ENTRY_EXPORT` to its
/// ASCII export name (if named). Used at runtime on Windows to cross-check `WS2_32.dll` ordinals
/// directly against the live system DLL.
pub fn resolve_pe64_export_ordinal(image: &[u8], ordinal: u16) -> Result<Option<&str>, PeError> {
    let hdr = parse_pe64_header(image)?;
    let Some((exp_rva, _exp_size)) = read_data_dir(image, &hdr, DATA_DIR_EXPORT_IDX)? else {
        return Ok(None);
    };
    let bound_len = image.len().min(hdr.size_of_image);
    if exp_rva
        .checked_add(EXPORT_DIR_BYTES)
        .is_none_or(|end| end > bound_len)
    {
        return Err(PeError::Truncated);
    }
    let ord_base = read_u32(image, exp_rva.checked_add(16).ok_or(PeError::InvalidRva)?)?;
    let num_names = usize::try_from(read_u32(
        image,
        exp_rva.checked_add(24).ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;
    let names_rva = usize::try_from(read_u32(
        image,
        exp_rva.checked_add(32).ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;
    let ords_rva = usize::try_from(read_u32(
        image,
        exp_rva.checked_add(36).ok_or(PeError::InvalidRva)?,
    )?)
    .map_err(|_| PeError::InvalidRva)?;

    let Some(target_idx) = u32::from(ordinal).checked_sub(ord_base) else {
        return Ok(None);
    };
    let max_names = bound_len.saturating_sub(ords_rva) / 2;
    let count = num_names.min(max_names);
    for i in 0..count {
        let ord_off = ords_rva
            .checked_add(i.checked_mul(2).ok_or(PeError::InvalidRva)?)
            .ok_or(PeError::InvalidRva)?;
        let entry_idx = u32::from(read_u16(image, ord_off)?);
        if entry_idx == target_idx {
            let name_ptr_off = names_rva
                .checked_add(i.checked_mul(4).ok_or(PeError::InvalidRva)?)
                .ok_or(PeError::InvalidRva)?;
            let sym_rva =
                usize::try_from(read_u32(image, name_ptr_off)?).map_err(|_| PeError::InvalidRva)?;
            return read_cstr(image, sym_rva).map(Some);
        }
    }
    Ok(None)
}
