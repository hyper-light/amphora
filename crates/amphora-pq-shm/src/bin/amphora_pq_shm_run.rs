//! Unified cross-OS launcher CLI (`amphora-pq-shm-run`) enabling transparent `--pg-shm`
//! auto-upgrade for unmodified PostgreSQL clients across macOS, Linux (glibc & musl), and Windows
//! (`x86_64` & `aarch64`).

#![cfg_attr(windows, allow(unsafe_code))]

use std::ffi::OsString;
use std::io::Write;
use std::path::Path;
use std::process::ExitCode;

use amphora_pq_shm::launcher::{
    LauncherAction, LauncherConfig, USAGE, infer_pg_args, parse_launcher_args,
    platform_lib_filename, resolve_shim_library,
};

fn write_stderr(msg: &str) {
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{msg}");
}

fn write_stdout(msg: &str) {
    let mut out = std::io::stdout().lock();
    let _ = write!(out, "{msg}");
}

#[cfg(unix)]
fn exec_with_shim(cfg: &LauncherConfig, lib_path: &Path) -> ExitCode {
    use std::os::unix::process::CommandExt;
    use std::process::Command;

    use amphora_pq_shm::launcher::prepend_colon_list;

    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args);

    #[cfg(target_os = "macos")]
    let preload_var = "DYLD_INSERT_LIBRARIES";
    #[cfg(not(target_os = "macos"))]
    let preload_var = "LD_PRELOAD";

    let existing = std::env::var_os(preload_var);
    let merged = prepend_colon_list(existing.as_deref(), lib_path.as_os_str());
    cmd.env(preload_var, merged);

    let inferred = infer_pg_args(&cfg.command, &cfg.args);
    if let Some(shm) = &cfg.shm_path {
        cmd.env("AMPHORA_PG_SHM", shm);
    }
    if let Some(dir) = &cfg.shm_dir {
        cmd.env("AMPHORA_PG_SHM_DIR", dir);
    }
    if let Some(port) = cfg.pg_port {
        cmd.env("AMPHORA_PG_PORT", port.to_string());
    } else if std::env::var_os("AMPHORA_PG_PORT").is_none()
        && let Some(port) = inferred.port
    {
        cmd.env("AMPHORA_PG_PORT", port.to_string());
    }
    if inferred.require_tls {
        cmd.env("AMPHORA_PG_SHM_TLS_REQUIRED", "1");
    }
    if cfg.log {
        cmd.env("AMPHORA_PG_SHM_LOG", "1");
    }

    let err = cmd.exec();
    write_stderr(&format!(
        "amphora-pq-shm-run: failed to exec `{}`: {err}",
        cfg.command.to_string_lossy()
    ));
    ExitCode::from(127)
}

#[cfg(windows)]
fn exec_with_shim(cfg: &LauncherConfig, lib_path: &Path) -> ExitCode {
    use amphora_pq_shm::launcher::build_win32_cmdline;
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::Diagnostics::Debug::WriteProcessMemory;
    use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
    use windows_sys::Win32::System::Memory::{
        MEM_COMMIT, MEM_RELEASE, MEM_RESERVE, PAGE_READWRITE, VirtualAllocEx, VirtualFreeEx,
    };
    use windows_sys::Win32::System::Threading::{
        CREATE_SUSPENDED, CreateProcessW, CreateRemoteThread, GetExitCodeProcess,
        GetExitCodeThread, INFINITE, LPTHREAD_START_ROUTINE, PROCESS_INFORMATION, ResumeThread,
        STARTUPINFOW, TerminateProcess, WaitForSingleObject,
    };

    fn wide_nul(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `self.0` is an owned Win32 kernel handle closed once on drop.
                unsafe { CloseHandle(self.0) };
            }
        }
    }

    // Inherit launcher overrides cleanly into the child process environment.
    let inferred = infer_pg_args(&cfg.command, &cfg.args);
    // SAFETY: single-threaded CLI main before spawning the child process.
    unsafe {
        if let Some(shm) = &cfg.shm_path {
            std::env::set_var("AMPHORA_PG_SHM", shm);
        }
        if let Some(dir) = &cfg.shm_dir {
            std::env::set_var("AMPHORA_PG_SHM_DIR", dir);
        }
        if let Some(port) = cfg.pg_port {
            std::env::set_var("AMPHORA_PG_PORT", port.to_string());
        } else if std::env::var_os("AMPHORA_PG_PORT").is_none()
            && let Some(port) = inferred.port
        {
            std::env::set_var("AMPHORA_PG_PORT", port.to_string());
        }
        if inferred.require_tls {
            std::env::set_var("AMPHORA_PG_SHM_TLS_REQUIRED", "1");
        }
        if cfg.log {
            std::env::set_var("AMPHORA_PG_SHM_LOG", "1");
        }
    }

    let abs_lib = std::fs::canonicalize(lib_path).unwrap_or_else(|_| lib_path.to_path_buf());
    // Strip `\\?\` extended-path prefix if present so `LoadLibraryW` resolves sibling paths cleanly.
    let lib_str = abs_lib.to_string_lossy();
    let clean_lib = lib_str.strip_prefix(r"\\?\").unwrap_or(&lib_str);
    let dll_wide: Vec<u16> = clean_lib.encode_utf16().chain(std::iter::once(0)).collect();
    let dll_bytes = dll_wide.len().saturating_mul(std::mem::size_of::<u16>());

    let cmdline = build_win32_cmdline(&cfg.command, &cfg.args);
    let mut cmdline_wide = wide_nul(&cmdline);

    // SAFETY: zeroed `STARTUPINFOW` with `cb` initialized per Win32 contract.
    let mut si: STARTUPINFOW = unsafe { std::mem::zeroed() };
    si.cb = u32::try_from(std::mem::size_of::<STARTUPINFOW>()).unwrap_or(0);
    // SAFETY: zeroed `PROCESS_INFORMATION` filled by `CreateProcessW`.
    let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };

    // SAFETY: `cmdline_wide` is a mutable NUL-terminated UTF-16 buffer; `si` and `pi` are live.
    let created = unsafe {
        CreateProcessW(
            std::ptr::null(),
            cmdline_wide.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
            CREATE_SUSPENDED,
            std::ptr::null(),
            std::ptr::null(),
            &raw const si,
            &raw mut pi,
        )
    };
    if created == 0 {
        let err = std::io::Error::last_os_error();
        write_stderr(&format!(
            "amphora-pq-shm-run: CreateProcessW failed for `{}`: {err}",
            cfg.command.to_string_lossy()
        ));
        return ExitCode::from(127);
    }

    let proc_guard = HandleGuard(pi.hProcess);
    let thread_guard = HandleGuard(pi.hThread);

    let k32_name = wide_nul("kernel32.dll");
    // SAFETY: `kernel32.dll` is always mapped in Win32 processes; `k32_name` is NUL-terminated.
    let k32 = unsafe { GetModuleHandleW(k32_name.as_ptr()) };
    let load_lib_proc = if k32.is_null() {
        None
    } else {
        // SAFETY: static ASCII name `"LoadLibraryW"` resolved inside `kernel32.dll`.
        unsafe { GetProcAddress(k32, c"LoadLibraryW".as_ptr().cast::<u8>()) }
    };
    let Some(load_lib_fn) = load_lib_proc else {
        // SAFETY: terminate suspended child cleanly before exiting on injection failure.
        unsafe { TerminateProcess(proc_guard.0, 1) };
        write_stderr("amphora-pq-shm-run: could not resolve kernel32!LoadLibraryW");
        return ExitCode::from(1);
    };

    // SAFETY: allocates UTF-16 DLL path buffer in the suspended child process.
    let remote_buf = unsafe {
        VirtualAllocEx(
            proc_guard.0,
            std::ptr::null(),
            dll_bytes,
            MEM_COMMIT | MEM_RESERVE,
            PAGE_READWRITE,
        )
    };
    if remote_buf.is_null() {
        let err = std::io::Error::last_os_error();
        // SAFETY: terminate suspended child cleanly before exiting on injection failure.
        unsafe { TerminateProcess(proc_guard.0, 1) };
        write_stderr(&format!("amphora-pq-shm-run: VirtualAllocEx failed: {err}"));
        return ExitCode::from(1);
    }

    let mut written: usize = 0;
    // SAFETY: writes `dll_bytes` from live `dll_wide` into `remote_buf` allocated above.
    let wrote = unsafe {
        WriteProcessMemory(
            proc_guard.0,
            remote_buf,
            dll_wide.as_ptr().cast(),
            dll_bytes,
            &raw mut written,
        )
    };
    if wrote == 0 || written != dll_bytes {
        let err = std::io::Error::last_os_error();
        // SAFETY: freeing remote allocation and terminating suspended child on error.
        unsafe {
            VirtualFreeEx(proc_guard.0, remote_buf, 0, MEM_RELEASE);
            TerminateProcess(proc_guard.0, 1);
        }
        write_stderr(&format!(
            "amphora-pq-shm-run: WriteProcessMemory failed: {err}"
        ));
        return ExitCode::from(1);
    }

    // SAFETY: `LoadLibraryW` has signature `extern "system" fn(*mut c_void) -> HMODULE`, matching
    // `LPTHREAD_START_ROUTINE` (`extern "system" fn(*mut c_void) -> u32`) ABI on Windows x64/ARM64.
    let start_routine: LPTHREAD_START_ROUTINE = Some(unsafe {
        std::mem::transmute::<
            unsafe extern "system" fn() -> isize,
            unsafe extern "system" fn(*mut core::ffi::c_void) -> u32,
        >(load_lib_fn)
    });

    // SAFETY: spawns remote thread calling `LoadLibraryW(remote_buf)` in suspended child.
    let remote_thread = unsafe {
        CreateRemoteThread(
            proc_guard.0,
            std::ptr::null(),
            0,
            start_routine,
            remote_buf,
            0,
            std::ptr::null_mut(),
        )
    };
    if remote_thread.is_null() {
        let err = std::io::Error::last_os_error();
        // SAFETY: freeing remote buffer and terminating suspended child on error.
        unsafe {
            VirtualFreeEx(proc_guard.0, remote_buf, 0, MEM_RELEASE);
            TerminateProcess(proc_guard.0, 1);
        }
        write_stderr(&format!(
            "amphora-pq-shm-run: CreateRemoteThread failed: {err}"
        ));
        return ExitCode::from(1);
    }
    let remote_guard = HandleGuard(remote_thread);

    // SAFETY: wait for `LoadLibraryW` (and `DllMain` IAT installation) to complete before resuming.
    unsafe { WaitForSingleObject(remote_guard.0, INFINITE) };
    let mut remote_exit: u32 = 0;
    // SAFETY: query `LoadLibraryW` return low-32 bits (0 on load failure).
    let got_remote = unsafe { GetExitCodeThread(remote_guard.0, &raw mut remote_exit) };
    // SAFETY: release remote path buffer now that `LoadLibraryW` has returned.
    unsafe { VirtualFreeEx(proc_guard.0, remote_buf, 0, MEM_RELEASE) };
    drop(remote_guard);

    if got_remote == 0 || remote_exit == 0 {
        // SAFETY: DLL failed to load in child; terminate suspended process cleanly.
        unsafe { TerminateProcess(proc_guard.0, 1) };
        write_stderr(&format!(
            "amphora-pq-shm-run: child failed to load interposer DLL `{clean_lib}`"
        ));
        return ExitCode::from(1);
    }

    // SAFETY: resume child main thread now that Winsock2 IAT hooks are installed.
    let prev_suspend = unsafe { ResumeThread(thread_guard.0) };
    if prev_suspend == u32::MAX {
        let err = std::io::Error::last_os_error();
        // SAFETY: terminate stuck child cleanly.
        unsafe { TerminateProcess(proc_guard.0, 1) };
        write_stderr(&format!("amphora-pq-shm-run: ResumeThread failed: {err}"));
        return ExitCode::from(1);
    }

    // SAFETY: wait for child process completion and propagate its exact exit status.
    unsafe { WaitForSingleObject(proc_guard.0, INFINITE) };
    let mut exit_code: u32 = 1;
    // SAFETY: reads child exit code into live local variable.
    let _ = unsafe { GetExitCodeProcess(proc_guard.0, &raw mut exit_code) };
    let _ = (proc_guard, thread_guard);
    if exit_code == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(u8::try_from(exit_code).unwrap_or(1).max(1))
    }
}

fn main() -> ExitCode {
    let raw_args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let cfg = match parse_launcher_args(&raw_args) {
        Ok(LauncherAction::Help) => {
            write_stdout(USAGE);
            return ExitCode::SUCCESS;
        }
        Ok(LauncherAction::Run(cfg)) => cfg,
        Err(err) => {
            write_stderr(&format!("amphora-pq-shm-run: {err}"));
            return ExitCode::from(2);
        }
    };

    let exe_path = std::env::current_exe().ok();
    let env_lib = std::env::var_os("AMPHORA_PG_SHM_LIB");
    let lib_path = match resolve_shim_library(
        exe_path.as_deref(),
        cfg.lib_override.as_deref(),
        env_lib.as_deref(),
        platform_lib_filename(),
        |p| p.is_file(),
    ) {
        Ok(p) => p,
        Err(err) => {
            write_stderr(&format!("amphora-pq-shm-run: {err}"));
            return ExitCode::from(1);
        }
    };

    exec_with_shim(&cfg, &lib_path)
}
