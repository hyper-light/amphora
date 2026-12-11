//! The settings a wait for a row obeys, `deadlock_timeout` and `lock_timeout`, the level a
//! transaction begins at, `default_transaction_isolation`, and what a commit waits for before it is
//! acknowledged, `synchronous_commit` (REL_19_0 src/backend/utils/misc/guc_parameters.dat), their
//! values read and shown as guc.c's `parse_int`, `parse_enum` and `ShowGUCOption` do, given by the
//! startup packet as `process_startup_options` takes them, and the values a transaction that rolls
//! back undoes.

use std::time::Duration;

use amphora_engine::storage::versioned::switch::Level;

use super::session::WaitLimits;
use super::wire::{PgError, SqlState};

/// What a commit waits for before it is acknowledged (REL_19_0 src/include/access/xact.h,
/// `SyncCommitLevel`). Only `Off` waits for nothing. Every other value waits until the commit is
/// durable here, which is all 19 waits for with no synchronous standby; in a replicated cluster
/// every value waits for the commit's quorum, which decides the commit itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynchronousCommit {
    Off,
    Local,
    RemoteWrite,
    On,
    RemoteApply,
}

/// The timeouts in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Values {
    deadlock_timeout: i32,
    lock_timeout: i32,
    default_transaction_isolation: Level,
    synchronous_commit: SynchronousCommit,
}

/// A session's values, and those it started with, which RESET and SET TO DEFAULT go back to
/// (guc.c's `reset_val`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    now: Values,
    startup: Values,
}

/// The values 19 boots with.
impl Default for Settings {
    fn default() -> Self {
        let boot = Values {
            deadlock_timeout: 1000,
            lock_timeout: 0,
            default_transaction_isolation: Level::ReadCommitted,
            synchronous_commit: SynchronousCommit::On,
        };
        Self {
            now: boot,
            startup: boot,
        }
    }
}

/// One of them: what its value is, and whether only a superuser sets it (`PGC_SUSET`).
struct Setting {
    name: &'static str,
    superuser: bool,
    kind: Kind,
}

/// A value's kind, as guc.c's `config_int` and `config_enum`.
#[derive(Clone, Copy)]
enum Kind {
    /// A `GUC_UNIT_MS` integer: its least value (the greatest is `INT_MAX`).
    Milliseconds {
        least: i32,
        value: fn(&mut Values) -> &mut i32,
    },
    /// An isolation level, one of [`LEVELS`].
    Isolation {
        value: fn(&mut Values) -> &mut Level,
    },
    /// One of [`SYNCHRONOUS_COMMITS`], by any of its spellings.
    Commit {
        value: fn(&mut Values) -> &mut SynchronousCommit,
    },
}

const SETTINGS: [Setting; 4] = [
    Setting {
        name: "deadlock_timeout",
        superuser: true,
        kind: Kind::Milliseconds {
            least: 1,
            value: |s| &mut s.deadlock_timeout,
        },
    },
    Setting {
        name: "lock_timeout",
        superuser: false,
        kind: Kind::Milliseconds {
            least: 0,
            value: |s| &mut s.lock_timeout,
        },
    },
    Setting {
        name: "default_transaction_isolation",
        superuser: false,
        kind: Kind::Isolation {
            value: |s| &mut s.default_transaction_isolation,
        },
    },
    Setting {
        name: "synchronous_commit",
        superuser: false,
        kind: Kind::Commit {
            value: |s| &mut s.synchronous_commit,
        },
    },
];

/// The levels in `isolation_level_options`' order (REL_19_0 src/backend/utils/misc/guc_tables.c),
/// which a refused value's hint lists.
const LEVELS: [Level; 4] = [
    Level::Serializable,
    Level::RepeatableRead,
    Level::ReadCommitted,
    Level::ReadUncommitted,
];

/// `synchronous_commit_options` (guc_tables.c), in its order: the names a refused value's hint
/// lists, and SHOW answers.
const SYNCHRONOUS_COMMITS: [(&str, SynchronousCommit); 5] = [
    ("local", SynchronousCommit::Local),
    ("remote_write", SynchronousCommit::RemoteWrite),
    ("remote_apply", SynchronousCommit::RemoteApply),
    ("on", SynchronousCommit::On),
    ("off", SynchronousCommit::Off),
];

/// The spellings of on and off it takes besides, which no hint lists (its `hidden` entries).
const SYNCHRONOUS_COMMIT_SPELLINGS: [(&str, SynchronousCommit); 6] = [
    ("true", SynchronousCommit::On),
    ("false", SynchronousCommit::Off),
    ("yes", SynchronousCommit::On),
    ("no", SynchronousCommit::Off),
    ("1", SynchronousCommit::On),
    ("0", SynchronousCommit::Off),
];

/// The name 19 gives `level`.
#[must_use]
pub const fn level_name(level: Level) -> &'static str {
    match level {
        Level::Serializable => "serializable",
        Level::RepeatableRead => "repeatable read",
        Level::ReadCommitted => "read committed",
        Level::ReadUncommitted => "read uncommitted",
    }
}

/// The level `name` names, its case folded as `config_enum_lookup_by_name` folds it.
#[must_use]
pub fn level_named(name: &str) -> Option<Level> {
    LEVELS
        .into_iter()
        .find(|level| level_name(*level).eq_ignore_ascii_case(name))
}

/// `convert_to_base_unit`'s time units (guc.c's `time_unit_conversion_table`) in milliseconds, largest
/// first.
const UNITS: [(&str, f64); 6] = [
    ("d", 86_400_000.0),
    ("h", 3_600_000.0),
    ("min", 60_000.0),
    ("s", 1000.0),
    ("ms", 1.0),
    ("us", 0.001),
];

impl Settings {
    /// The values a session starts with: those 19 boots with, as the startup packet's `options`
    /// switches and then its other parameters set them (`process_startup_options`, REL_19_0
    /// src/backend/utils/init/postinit.c). A setting Amphora doesn't have is left to who reads it.
    pub fn at_startup(parameters: &[(String, String)], superuser: bool) -> Result<Self, PgError> {
        let mut given = Vec::new();
        let (options, named): (Vec<_>, Vec<_>) =
            parameters.iter().partition(|(name, _)| name == "options");
        for (_, switches) in options {
            given.extend(switched(switches)?);
        }
        given.extend(named.into_iter().cloned());
        let mut settings = Self::default();
        for (name, value) in given {
            if Self::has(&name) {
                settings = settings.with(&name, Some(&value), superuser)?;
            }
        }
        settings.startup = settings.now;
        Ok(settings)
    }

    fn setting(name: &str) -> Option<&'static Setting> {
        SETTINGS.iter().find(|s| s.name.eq_ignore_ascii_case(name))
    }

    /// Whether `name` is one of them (`guc_name_compare` folds its case).
    #[must_use]
    pub fn has(name: &str) -> bool {
        Self::setting(name).is_some()
    }

    fn known(name: &str) -> Result<&'static Setting, PgError> {
        Self::setting(name).ok_or_else(|| {
            PgError::error(
                SqlState::new("42704"),
                format!("unrecognized configuration parameter \"{name}\""),
            )
        })
    }

    /// These with `name` as `value` has it, none for what the session started with.
    pub fn with(
        mut self,
        name: &str,
        value: Option<&str>,
        superuser: bool,
    ) -> Result<Self, PgError> {
        let setting = Self::known(name)?;
        if setting.superuser && !superuser {
            return Err(PgError::error(
                SqlState::new("42501"),
                format!("permission denied to set parameter \"{}\"", setting.name),
            ));
        }
        let Self { now, startup } = &mut self;
        match setting.kind {
            Kind::Milliseconds {
                least,
                value: field,
            } => {
                *field(now) = match value {
                    Some(text) => milliseconds(setting.name, least, text)?,
                    None => *field(startup),
                };
            }
            Kind::Isolation { value: field } => {
                *field(now) = match value {
                    Some(text) => isolation(setting.name, text)?,
                    None => *field(startup),
                };
            }
            Kind::Commit { value: field } => {
                *field(now) = match value {
                    Some(text) => synchronous_commit(setting.name, text)?,
                    None => *field(startup),
                };
            }
        }
        Ok(self)
    }

    /// `name`'s canonical name and its value as SHOW gives it: a time in the largest unit that holds
    /// it exactly (`convert_int_from_base_unit`), a level or a commit's wait by its name.
    pub fn show(mut self, name: &str) -> Result<(&'static str, String), PgError> {
        let setting = Self::known(name)?;
        let shown = match setting.kind {
            Kind::Milliseconds { value, .. } => {
                let value = *value(&mut self.now);
                UNITS
                    .iter()
                    .filter(|(_, size)| *size >= 1.0)
                    .find(|(_, size)| value > 0 && f64::from(value) % size == 0.0)
                    .map_or_else(
                        || value.to_string(),
                        |(unit, size)| format!("{}{unit}", f64::from(value) / size),
                    )
            }
            Kind::Isolation { value } => level_name(*value(&mut self.now)).to_owned(),
            Kind::Commit { value } => {
                let commit = *value(&mut self.now);
                SYNCHRONOUS_COMMITS
                    .iter()
                    .find(|(_, named)| *named == commit)
                    .map_or_else(String::new, |(name, _)| (*name).to_owned())
            }
        };
        Ok((setting.name, shown))
    }

    /// The level a transaction begins at when it names none (`DefaultXactIsoLevel`).
    #[must_use]
    pub fn default_isolation(self) -> Level {
        self.now.default_transaction_isolation
    }

    /// Whether a commit is acknowledged before it is durable (`synchronous_commit = off`).
    #[must_use]
    pub fn commits_asynchronously(self) -> bool {
        self.now.synchronous_commit == SynchronousCommit::Off
    }

    /// The deadlines of a wait that begins now.
    #[must_use]
    pub fn wait_limits(self) -> WaitLimits {
        let span = |ms: i32| Duration::from_millis(u64::try_from(ms).unwrap_or(0));
        WaitLimits {
            deadlock: span(self.now.deadlock_timeout),
            lock: (self.now.lock_timeout > 0).then(|| span(self.now.lock_timeout)),
        }
    }
}

/// `parse_int` of a `GUC_UNIT_MS` value (guc.c): a number, a fraction rounded to even, and a unit if
/// any; then the range `parse_and_validate_value` holds it to.
fn milliseconds(name: &str, least: i32, text: &str) -> Result<i32, PgError> {
    let trimmed = text.trim();
    let at = trimmed
        .find(|c: char| c.is_ascii_alphabetic())
        .unwrap_or(trimmed.len());
    let (number, unit) = trimmed.split_at(at);
    let size = match unit.trim_end() {
        "" => Some(1.0),
        unit => UNITS
            .iter()
            .find(|(name, _)| *name == unit)
            .map(|(_, size)| *size),
    };
    let invalid = || {
        PgError::error(
            SqlState::new("22023"),
            format!("invalid value for parameter \"{name}\": \"{text}\""),
        )
    };
    let Ok(number) = number.trim_end().parse::<f64>() else {
        return Err(invalid());
    };
    let Some(size) = size else {
        return Err(invalid().with_hint(
            "Valid units for this parameter are \"us\", \"ms\", \"s\", \"min\", \"h\", and \"d\".",
        ));
    };
    let value = (number * size).round_ties_even();
    if value.is_nan() || value > f64::from(i32::MAX) || value < f64::from(i32::MIN) {
        return Err(invalid().with_hint("Value exceeds integer range."));
    }
    if value < f64::from(least) {
        return Err(PgError::error(
            SqlState::new("22023"),
            format!(
                "{value} ms is outside the valid range for parameter \"{name}\" ({least} ms .. {} ms)",
                i32::MAX
            ),
        ));
    }
    // Within i32's range, and whole.
    format!("{value}").parse().map_err(|_| invalid())
}

/// `parse_enum` of a level (guc.c): one of [`LEVELS`] by name, or `22023` with the names it takes.
fn isolation(name: &str, text: &str) -> Result<Level, PgError> {
    level_named(text).ok_or_else(|| no_such_value(name, text, LEVELS.into_iter().map(level_name)))
}

/// `parse_enum` of what a commit waits for, its case folded.
fn synchronous_commit(name: &str, text: &str) -> Result<SynchronousCommit, PgError> {
    SYNCHRONOUS_COMMITS
        .iter()
        .chain(&SYNCHRONOUS_COMMIT_SPELLINGS)
        .find(|(spelled, _)| spelled.eq_ignore_ascii_case(text))
        .map(|(_, commit)| *commit)
        .ok_or_else(|| {
            no_such_value(
                name,
                text,
                SYNCHRONOUS_COMMITS.iter().map(|(name, _)| *name),
            )
        })
}

/// The refusal of an enumerated setting's value it has no name for, with the names it takes.
fn no_such_value<'a>(name: &str, text: &str, names: impl Iterator<Item = &'a str>) -> PgError {
    let names: Vec<&str> = names.collect();
    PgError::error(
        SqlState::new("22023"),
        format!("invalid value for parameter \"{name}\": \"{text}\""),
    )
    .with_hint(format!("Available values: {}.", names.join(", ")))
}

/// The switches a server takes, each letter a `:` follows one with an argument
/// (`process_postgres_switches`, REL_19_0 src/backend/tcop/postgres.c).
const SWITCHES: &str = "B:bC:c:D:d:EeFf:h:ijk:lN:nOPp:r:S:sTt:v:W:-:";

/// Whether the switch `letter` takes an argument: none for a letter that is no switch.
fn takes_argument(letter: char) -> Option<bool> {
    let (_, after) = SWITCHES.split_once(letter).filter(|_| letter != ':')?;
    Some(after.starts_with(':'))
}

/// The settings the switches of a startup packet's `options` give, in order: each `-c name=value` and
/// `--name=value`, a `-` of the name an `_` (`ParseLongOption`). The other switches are read past,
/// with their arguments, as `pg_getopt` reads them (src/port/pg_getopt_ctx.c); what is no switch is
/// refused `42601`.
fn switched(options: &str) -> Result<Vec<(String, String)>, PgError> {
    let invalid = |text: String| PgError::error(SqlState::SYNTAX_ERROR, text);
    let misplaced = |word: &str| {
        invalid(format!(
            "invalid command-line argument for server process: {word}"
        ))
    };
    let mut words = split_options(options).into_iter();
    let mut given = Vec::new();
    while let Some(word) = words.next() {
        let Some(letters) = word.strip_prefix('-').filter(|l| !l.is_empty()) else {
            return Err(misplaced(&word));
        };
        if letters == "-" {
            return match words.next() {
                Some(word) => Err(misplaced(&word)),
                None => Ok(given),
            };
        }
        let mut rest = letters.chars();
        while let Some(letter) = rest.next() {
            if !takes_argument(letter).ok_or_else(|| misplaced(&word))? {
                continue;
            }
            let attached = rest.as_str();
            let argument = if attached.is_empty() {
                words.next().ok_or_else(|| misplaced(&word))?
            } else {
                attached.to_owned()
            };
            if matches!(letter, 'c' | '-') {
                let Some((name, value)) = argument.split_once('=') else {
                    let switch = if letter == 'c' { "-c " } else { "--" };
                    return Err(invalid(format!("{switch}{argument} requires a value")));
                };
                given.push((name.replace('-', "_"), value.to_owned()));
            }
            break;
        }
    }
    Ok(given)
}

/// The words of `options`, split at each space a `\` doesn't escape (`pg_split_opts`, REL_19_0
/// src/backend/utils/init/postinit.c).
fn split_options(options: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut escaped = false;
    for c in options.chars() {
        if c.is_ascii_whitespace() && !escaped {
            words.extend(word.take());
        } else if c == '\\' && !escaped {
            escaped = true;
            word.get_or_insert_default();
        } else {
            escaped = false;
            word.get_or_insert_default().push(c);
        }
    }
    words.extend(word);
    words
}

/// A session's value that a transaction may change: what it is now, what it becomes if the transaction
/// commits (`SET LOCAL` changes only the first), and what it goes back to if it doesn't (guc.c's
/// `AtEOXact_GUC`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Transactional<T> {
    current: T,
    session: T,
    committed: T,
}

impl<T: Copy> Transactional<T> {
    pub fn current(&self) -> T {
        self.current
    }

    pub fn session(&self) -> T {
        self.session
    }

    /// Out of a block: for good.
    pub fn set(&mut self, value: T) {
        self.current = value;
        self.session = value;
        self.committed = value;
    }

    pub fn set_in_block(&mut self, current: T, session: T) {
        self.current = current;
        self.session = session;
    }

    pub fn set_local(&mut self, value: T) {
        self.current = value;
    }

    pub fn commit(&mut self) {
        self.committed = self.session;
        self.current = self.session;
    }

    pub fn rollback(&mut self) {
        self.current = self.committed;
        self.session = self.committed;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// T-PG.15.3: a role that is no superuser may not set `deadlock_timeout` (`PGC_SUSET`), and may set
    /// `lock_timeout`.
    #[test]
    fn t_pg_15_3_only_a_superuser_sets_deadlock_timeout() {
        let set = |name, superuser| Settings::default().with(name, Some("5s"), superuser);
        let refused = set("deadlock_timeout", false).unwrap_err();
        assert_eq!(refused.code.code(), "42501");
        assert_eq!(
            refused.message,
            "permission denied to set parameter \"deadlock_timeout\""
        );
        let set = set("lock_timeout", false).unwrap();
        assert_eq!(set.wait_limits().lock, Some(Duration::from_secs(5)));
        assert!(
            Settings::default()
                .with("deadlock_timeout", Some("5s"), true)
                .is_ok()
        );
    }
}
