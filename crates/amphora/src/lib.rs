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
//! Amphora: the database kiln keeps every record in: KilnDB made a product (docs/design/README.md,
//! STATUS.md).
//!
//! - [`audit`]: the audit log (CP-T1.7): RFC 6962's Merkle tree over Records, verified on read.
//! - [`store`]: a database's commit pipeline and its readers (CP-T1.1): one writer with a group
//!   commit and no timer, durable beside it by a flusher, readers on connections of their own, and
//!   no checkpoint in a commit's way.
//! - [`groups`]: a store in groups on one node, keys spread over them by hash, so writes go on in
//!   parallel.
//! - [`reshard`]: groups that split, merge and move themselves by measured size and load, fenced,
//!   by copy, catch-up and a brief cutover (CP-T1.9).
//! - [`db`]: stores on Amphora's engine (`crates/engine`).
//! - [`meter`]: what a store counts.
//! - [`regions`]: region-local groups under a global root (CP-T1.11): region labels, placement
//!   rules, routing that tries the reader's region first, and the simulated region lab.
//! - [`xgroup`]: transactions across groups (CP-T1.10): two-phase commit and Parallel Commits.
//! - [`memory`]: the memory this process may use, as the system says (the process's page pool is a
//!   part of it).
//! - [`postgres`]: PostgreSQL 19's wire protocol as a pure core (docs/design/postgres.md): the
//!   opening, SCRAM, the session's parameters and the simple query loop.
//!
//! - [`serve`]: Amphora on its own (CP-T1.13): one member of a replicated database as a server,
//!   its health, and the fire drills' load and loss count.
//!
//! The `amphora` binary says what it is ([`reply`]) and runs [`serve`]'s commands.

pub mod audit;
pub mod backup;
pub mod chunk;
pub mod chunk_cache;
#[cfg(feature = "server")]
pub mod daemon;
pub mod database;
pub mod db;
mod descriptors;
pub mod events;
pub mod groups;
pub mod identity;
#[cfg(feature = "server")]
pub mod lifecycle;
pub mod membership;
pub mod memory;
pub mod meta;
pub mod meter;
#[cfg(feature = "server")]
pub mod metrics_http;
pub mod placement;
pub mod postgres;
pub mod regions;
pub mod repair;
pub mod replication;
pub mod reshard;
pub mod schema_f1;
pub mod search;
#[cfg(feature = "server")]
pub mod serve;
pub mod sql;
#[cfg(feature = "server")]
pub mod sqlite_wire;
pub mod store;
mod striped;
pub mod transport;
pub mod xgroup;

pub use crate::database::replicated::OutgoingBound;

/// What `amphora` prints for its arguments, where, and the exit status.
#[cfg(feature = "cli")]
#[derive(Debug, PartialEq, Eq)]
pub struct Reply {
    pub text: String,
    pub to_stderr: bool,
    pub status: u8,
}

#[cfg(feature = "cli")]
pub const USAGE: &str = "usage: amphora [--version | --help]
       amphora start [--data DIR] [--sqlite-engine versioned|store] [--deadline-ms MS] [--max-connections N]
                     [--pg ADDR|off] [--pg-unix-dir DIR|off] [--pg-shm PATH|off] [--roles FILE]
                     [--listen ADDR|off] [--local PATH|off] [--metrics ADDR|off]
                     [--cert PEM --key PEM [--roots PEM] [--tls-mode required|optional]]
                     [--peers ID@HOST:PORT,... --node ID [--region NAME]
                      [--durability persisted|replicated] [--fates NODE=FATE,...] [--spanning N]]
       amphora sql [TARGET] [--dialect sqlite|postgres] [QUERY]
       amphora bench [--data DIR] [--rows N]
       amphora status TARGET
       amphora backup DB ARCHIVE_DIR
       amphora restore ARCHIVE_DIR DEST_DB [--at-second S]
       amphora serve|health|ask|member|drill ...
       amphora postgres --listen ADDR --roles FILE --database FILE [--cert PEM --key PEM] [--max-connections N]
";

#[cfg(feature = "cli")]
const HELP: &str =
    "amphora: Amphora, the database kiln keeps every record in: KilnDB made a product.\n";

/// The name, the version and the commit it was built from: `AMPHORA_COMMIT` at build time, which
/// kiln CI sets, else "unknown commit".
#[must_use]
pub fn version_line() -> String {
    let commit = option_env!("AMPHORA_COMMIT").unwrap_or("unknown commit");
    format!("amphora {} ({commit})\n", env!("CARGO_PKG_VERSION"))
}

/// The reply to the binary's arguments; `None` stands for an argument that isn't Unicode.
#[cfg(feature = "cli")]
#[must_use]
pub fn reply(args: &[Option<String>]) -> Reply {
    let refuse = |why: String| Reply {
        text: format!("amphora: {why}\n{USAGE}"),
        to_stderr: true,
        status: 2,
    };
    match args {
        [Some(a)] if a == "--version" || a == "-V" => Reply {
            text: version_line(),
            to_stderr: false,
            status: 0,
        },
        [Some(a)] if a == "--help" || a == "-h" => Reply {
            text: format!("{HELP}{USAGE}"),
            to_stderr: false,
            status: 0,
        },
        [] => Reply {
            text: USAGE.to_owned(),
            to_stderr: true,
            status: 2,
        },
        _ if args.iter().any(Option::is_none) => refuse("an argument isn't Unicode".to_owned()),
        _ => refuse(format!(
            "unknown arguments: {}",
            args.iter().flatten().cloned().collect::<Vec<_>>().join(" ")
        )),
    }
}
