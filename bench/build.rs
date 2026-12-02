//! Links `amphora-bench` against the host's SQLite 3.54.1 library on Unix (Homebrew keg-only
//! `/opt/homebrew/opt/sqlite/lib` on macOS arm64, `SQLITE3_LIB_DIR`, or `pkg-config` on Linux)
//! so competitor SQLite benchmarks execute against the required release rather than rusqlite's
//! older bundled 3.53.2 amalgamation.

use std::env;
use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=SQLITE3_LIB_DIR");
    println!("cargo:rerun-if-env-changed=SQLITE3_STATIC");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");

    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        return;
    }

    if let Ok(dir) = env::var("SQLITE3_LIB_DIR") {
        link_from_dir(Path::new(&dir));
        return;
    }

    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        for candidate in ["/opt/homebrew/opt/sqlite/lib", "/usr/local/opt/sqlite/lib"] {
            let dir = Path::new(candidate);
            if dir.join("libsqlite3.a").is_file() || dir.join("libsqlite3.dylib").is_file() {
                link_from_dir(dir);
                return;
            }
        }
    }

    if link_via_pkg_config() {
        return;
    }

    println!("cargo:rustc-link-lib=dylib=sqlite3");
}

fn link_from_dir(dir: &Path) {
    let force_dynamic = env::var("SQLITE3_STATIC").as_deref() == Ok("0");
    let static_archive = dir.join("libsqlite3.a");
    println!("cargo:rustc-link-search=native={}", dir.display());
    if !force_dynamic && static_archive.is_file() {
        println!("cargo:rustc-link-lib=static=sqlite3");
        if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
            println!("cargo:rustc-link-lib=dylib=z");
        } else {
            emit_pkg_config_private_libs(dir);
        }
    } else {
        println!("cargo:rustc-link-lib=dylib=sqlite3");
    }
}

fn emit_pkg_config_private_libs(dir: &Path) {
    let mut cmd = Command::new("pkg-config");
    cmd.args(["--libs", "--static", "sqlite3"]);
    let pc_dir = dir.join("pkgconfig");
    if pc_dir.is_dir() {
        cmd.env("PKG_CONFIG_PATH", pc_dir);
    }
    if let Ok(out) = cmd.output()
        && out.status.success()
        && let Ok(text) = String::from_utf8(out.stdout)
    {
        emit_linker_flags(&text, false);
    }
}

fn link_via_pkg_config() -> bool {
    let Ok(out) = Command::new("pkg-config")
        .args(["--libs", "sqlite3"])
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let Ok(text) = String::from_utf8(out.stdout) else {
        return false;
    };
    emit_linker_flags(&text, true)
}

fn emit_linker_flags(flags: &str, include_sqlite3: bool) -> bool {
    let mut emitted_sqlite = false;
    for token in flags.split_whitespace() {
        if let Some(path) = token.strip_prefix("-L")
            && !path.is_empty()
        {
            println!("cargo:rustc-link-search=native={path}");
        } else if let Some(lib) = token.strip_prefix("-l")
            && !lib.is_empty()
        {
            if lib == "sqlite3" {
                if !include_sqlite3 {
                    continue;
                }
                emitted_sqlite = true;
            }
            println!("cargo:rustc-link-lib=dylib={lib}");
        }
    }
    emitted_sqlite
}
