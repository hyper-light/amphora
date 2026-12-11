use std::env;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;

fn emit(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
}

fn main() {
    emit("cargo:rerun-if-changed=src/macos_interpose.c");
    emit("cargo:rerun-if-env-changed=CC");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os != "macos" {
        return;
    }

    let out_dir = match env::var("OUT_DIR") {
        Ok(dir) => PathBuf::from(dir),
        Err(_) => std::process::abort(),
    };
    let obj_path = out_dir.join("macos_interpose.o");
    let lib_path = out_dir.join("libamphora_macos_interpose.a");

    let cc = env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let opt = if env::var("OPT_LEVEL").as_deref() == Ok("0") {
        "-O0"
    } else {
        "-O2"
    };

    let status = Command::new(&cc)
        .args([
            "-c",
            opt,
            "-fPIC",
            "-Wall",
            "-Wextra",
            "-Werror",
            "src/macos_interpose.c",
            "-o",
        ])
        .arg(&obj_path)
        .status();
    match status {
        Ok(s) if s.success() => {}
        _ => std::process::abort(),
    }

    let ar_status = Command::new("ar")
        .args(["crs"])
        .arg(&lib_path)
        .arg(&obj_path)
        .status();
    match ar_status {
        Ok(s) if s.success() => {}
        _ => std::process::abort(),
    }

    emit(&format!(
        "cargo:rustc-link-search=native={}",
        out_dir.display()
    ));
    emit("cargo:rustc-link-lib=static:+whole-archive,-bundle=amphora_macos_interpose");
}
