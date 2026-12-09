//! Bounded full-image `.v2` adoption before any resolved `Versioned` delta (U15 / CP-T1.8;
//! `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).

use std::io::Cursor;
use std::path::{Path, PathBuf};

use amphora_api::{self as api, Refusal, replication::Bootstrap};
use amphora_engine::Value;
use amphora_engine::storage::versioned::durable::SNAPSHOT_V2_MAGIC;
use amphora_engine::storage::versioned::switch::AppliedReadPoint;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::db::Db;

const TABLE: &str = "CREATE TABLE IF NOT EXISTS __amphora_baseline (id INTEGER PRIMARY KEY CHECK(id = 1), source TEXT NOT NULL, identity BLOB NOT NULL, complete INTEGER NOT NULL, received TEXT NOT NULL, total TEXT NOT NULL, image BLOB NOT NULL)";
pub(super) const PREFIX: &[u8] = b"amphora.seed.v2\0";
const LEGACY_V1_PREFIX: &[u8] = b"amphora.seed.v1\0";

/// Whether a log entry is a `.v2` seed chunk.
pub(super) fn is_seed(bytes: &[u8]) -> bool {
    bytes.starts_with(PREFIX)
}

/// Whether a log entry carries a retired `.v1` seed prefix (refused fail-closed before mutation).
pub(super) fn is_legacy_seed(bytes: &[u8]) -> bool {
    bytes.starts_with(LEGACY_V1_PREFIX)
}

/// The most a baseline image's encoding takes now: the memory budget's room for one image and what
/// an image's encoding adds to it (`image_envelope`, EN.1; SB.1).
fn image_bytes() -> Result<usize, Refusal> {
    let room = super::image_room()?;
    Ok(room.saturating_add(super::image_envelope(room)))
}

/// Format (postcard's wire format): what a seed's chunk entry adds past its image bytes, at the
/// most: the prefix; the declaration's source node, a `u64` varint, and its 32-byte identity, a
/// fixed array written whole; the offset and total, `u64` varints; and the image's length, a
/// `usize` varint (lane constants-20).
const FRAMING: usize = PREFIX
    .len()
    .saturating_add(super::U64_MOST)
    .saturating_add(32)
    .saturating_add(super::U64_MOST)
    .saturating_add(super::U64_MOST)
    .saturating_add(super::U64_MOST);

fn versioned_dir(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push("-versioned");
    PathBuf::from(os)
}

fn is_replica_db(db: &Db) -> Result<bool, Refusal> {
    if let Some(storage) = db.versioned_storage()
        && super::load_replica_marker_file(&storage)?.is_some()
    {
        return Ok(true);
    }
    let mut marked = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE name IN ('__amphora_replica', '__amphora_baseline') LIMIT 1",
        [],
        |_| {
            marked = true;
            Ok(false)
        },
    )
    .map_err(unavailable)?;
    Ok(marked)
}

/// Zero-mutation read-only check used by `Database::owner` before taking a lease file so refusing
/// a standalone `Versioned` database leaves its parent directory byte-unchanged.
pub(crate) fn is_replica_unleased(path: &Path) -> Result<bool, Refusal> {
    let has_path = path.try_exists().map_err(unavailable)?;
    let has_dir = versioned_dir(path).try_exists().map_err(unavailable)?;
    if !has_path && !has_dir {
        return Ok(false);
    }
    let db = Db::open_versioned_readonly(path).map_err(unavailable)?;
    is_replica_db(&db)
}

/// Inspect ownership before a startup importer opens the local writer. A pending baseline also
/// counts: a crash can occur after retaining the source but before the replica table is created.
/// Callers must still let the local open recheck under its own lease before writing.
pub fn is_replica(path: &Path) -> Result<bool, Refusal> {
    let has_path = path.try_exists().map_err(unavailable)?;
    let has_dir = versioned_dir(path).try_exists().map_err(unavailable)?;
    if !has_path && !has_dir {
        return Ok(false);
    }
    let descriptor = crate::descriptors::process()?.take("open descriptors", 1)?;
    let owner = crate::database::Owned::new(
        std::sync::Arc::new(crate::database::exclusive_file(path)?),
        descriptor,
        None,
    );
    let mut db = Db::open_versioned_readonly(path).map_err(unavailable)?;
    db.hold_owner(owner);
    is_replica_db(&db)
}

/// Inspect the explicitly chosen source under the product lease. Persist the returned declaration
/// for all initial members; this function never selects a source by connection or election order.
pub fn inspect_source(path: &Path, source_node: u64) -> Result<Bootstrap, Refusal> {
    if source_node == 0 {
        return Err(api::invalid("baseline source", "node ID must be positive"));
    }
    let descriptor = crate::descriptors::process()?.take("open descriptors", 1)?;
    let owner = crate::database::Owned::new(
        std::sync::Arc::new(crate::database::exclusive_file(path)?),
        descriptor,
        None,
    );
    let mut db = Db::open_versioned_readonly(path).map_err(unavailable)?;
    db.hold_owner(owner);
    let file_marker = if let Some(storage) = db.versioned_storage() {
        super::load_replica_marker_file(&storage)?
    } else {
        None
    };
    if table_exists(&db)? {
        let mut saved = None;
        db.query(
            "SELECT source, identity FROM __amphora_baseline WHERE id = 1",
            [],
            |row| {
                let source_node = row.get::<String>(0)?.parse::<u64>()?;
                let source_id: [u8; 32] = row
                    .get_value(1)
                    .to_blob()
                    .ok_or_else(|| anyhow::anyhow!("baseline identity is not a blob"))?
                    .try_into()?;
                saved = Some(Bootstrap {
                    source_node,
                    source_id,
                });
                Ok(false)
            },
        )
        .map_err(unavailable)?;
        let declaration = saved.ok_or_else(|| conflict("durable declaration is missing"))?;
        if let Some(marker) = &file_marker
            && marker.declaration.as_ref() != Some(&declaration)
        {
            return Err(conflict(
                "durable replica marker declaration differs from baseline table",
            ));
        }
        if declaration.source_node != source_node {
            return Err(conflict("inspection requested a different source node"));
        }
        return Ok(declaration);
    }
    if let Some(marker) = file_marker {
        return match marker.declaration {
            Some(declaration) => {
                if declaration.source_node != source_node {
                    Err(conflict("inspection requested a different source node"))
                } else {
                    Ok(declaration)
                }
            }
            None => Err(conflict(
                "an existing replica cannot be declared as a new source",
            )),
        };
    }
    let mut replica = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE name = '__amphora_replica' LIMIT 1",
        [],
        |_| {
            replica = true;
            Ok(false)
        },
    )
    .map_err(unavailable)?;
    if replica {
        return Err(conflict(
            "an existing replica cannot be declared as a new source",
        ));
    }
    let image = capture(&db)?;
    Ok(Bootstrap {
        source_node,
        source_id: identity(&image),
    })
}

#[derive(Debug)]
pub(super) struct Baseline {
    declaration: Option<Bootstrap>,
    source: bool,
    complete: bool,
    received: usize,
    total: usize,
    // Source: original complete `amphora.snapshot.v2\0` stream. Follower: committed prefix.
    image: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Chunk {
    declaration: Bootstrap,
    offset: u64,
    total: u64,
    image: Vec<u8>,
}

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal::Unavailable(error.to_string())
}

fn conflict(why: &str) -> Refusal {
    Refusal::Fenced(format!("baseline import: {why}"))
}

fn table_exists(db: &Db) -> Result<bool, Refusal> {
    let mut found = false;
    db.query(
        "SELECT name FROM sqlite_schema WHERE name = '__amphora_baseline'",
        [],
        |_| {
            found = true;
            Ok(false)
        },
    )
    .map_err(unavailable)?;
    Ok(found)
}

fn nonempty(db: &Db) -> Result<bool, Refusal> {
    let mut found = false;
    db.query(
        "SELECT name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' LIMIT 1",
        [],
        |_| {
            found = true;
            Ok(false)
        },
    )
    .map_err(unavailable)?;
    Ok(found)
}

fn identity(image: &[u8]) -> [u8; 32] {
    Sha256::digest(image).into()
}

fn capture(db: &Db) -> Result<Vec<u8>, Refusal> {
    if !nonempty(db)? {
        return Err(api::invalid(
            "baseline source",
            "source has no database image; fresh empty groups use no bootstrap declaration",
        ));
    }
    let storage = db
        .versioned_storage()
        .ok_or_else(|| unavailable("baseline capture requires versioned storage"))?;
    let limit = image_bytes()?;
    let mut image = Vec::new();
    storage.write_snapshot(&mut image).map_err(unavailable)?;
    api::bound("baseline image", image.len(), limit)?;
    Ok(image)
}

impl Baseline {
    /// Runs before bootstrap_db or replica metadata modifies the original source.
    pub(super) fn open(
        db: &mut Db,
        node: u64,
        declaration: Option<Bootstrap>,
        marked: bool,
        recovered: Option<(Option<Bootstrap>, bool)>,
    ) -> Result<Self, Refusal> {
        if declaration.as_ref().is_some_and(|d| d.source_node == 0) {
            return Err(api::invalid("baseline source", "node ID must be positive"));
        }
        if table_exists(db)? {
            let mut saved = None;
            db.query(
                "SELECT source, identity, complete, received, total, image FROM __amphora_baseline WHERE id = 1",
                [],
                |row| {
                    let source_node = row.get::<String>(0)?.parse::<u64>()?;
                    let source_id: [u8; 32] = row
                        .get_value(1)
                        .to_blob()
                        .ok_or_else(|| anyhow::anyhow!("baseline identity is not a blob"))?
                        .try_into()?;
                    let complete = match row.get::<i64>(2)? {
                        0 => false,
                        1 => true,
                        _ => anyhow::bail!("invalid baseline completion flag"),
                    };
                    let received = row.get::<String>(3)?.parse::<usize>()?;
                    let total = row.get::<String>(4)?.parse::<usize>()?;
                    api::bound("baseline image", total, image_bytes()?)?;
                    let image = row
                        .get_value(5)
                        .to_blob()
                        .ok_or_else(|| anyhow::anyhow!("baseline image is not a blob"))?;
                    api::bound("retained baseline image", image.len(), image_bytes()?)?;
                    saved = Some(Self {
                        declaration: Some(Bootstrap {
                            source_node,
                            source_id,
                        }),
                        source: node == source_node,
                        complete,
                        received,
                        total,
                        image: image.to_vec(),
                    });
                    Ok(false)
                },
            )
            .map_err(unavailable)?;
            let saved = saved.ok_or_else(|| conflict("durable declaration is missing"))?;
            if let Some((marker_declaration, true)) = &recovered
                && *marker_declaration != saved.declaration
            {
                return Err(conflict(
                    "durable replica marker declaration differs from baseline table",
                ));
            }
            if saved.declaration != declaration {
                return Err(conflict(
                    "configured source differs from durable declaration",
                ));
            }
            if saved.received > saved.total
                || (saved.complete && (saved.received != saved.total || !saved.image.is_empty()))
                || (!saved.complete
                    && saved.image.len()
                        != if saved.source {
                            saved.total
                        } else {
                            saved.received
                        })
            {
                return Err(conflict("durable seed cursor or image length differs"));
            }
            if !saved.complete
                && saved.source
                && saved
                    .declaration
                    .as_ref()
                    .is_none_or(|d| identity(&saved.image) != d.source_id)
            {
                return Err(conflict("retained source image identity differs"));
            }
            return Ok(saved);
        }
        if let Some((marker_declaration, true)) = recovered {
            if marker_declaration != declaration {
                return Err(conflict(
                    "configured source differs from durable declaration",
                ));
            }
            let source = declaration
                .as_ref()
                .is_some_and(|declared| node == declared.source_node);
            return Ok(Self {
                declaration,
                source,
                complete: true,
                received: 0,
                total: 0,
                image: Vec::new(),
            });
        }
        if marked && declaration.is_some() {
            return Err(conflict(
                "existing replica has no matching baseline declaration",
            ));
        }
        let has_data = nonempty(db)?;
        let Some(ref declared) = declaration else {
            if !marked && has_data {
                return Err(conflict(
                    "nonempty local database requires an explicit source declaration",
                ));
            }
            return Ok(Self {
                declaration: None,
                source: false,
                complete: true,
                received: 0,
                total: 0,
                image: Vec::new(),
            });
        };
        let source = node == declared.source_node;
        let image = if source {
            let image = capture(db)?;
            if identity(&image) != declared.source_id {
                return Err(conflict(
                    "source database identity differs from declaration",
                ));
            }
            image
        } else {
            if has_data {
                return Err(conflict("nonempty follower cannot adopt another source"));
            }
            Vec::new()
        };
        let baseline = Self {
            declaration,
            source,
            complete: false,
            received: 0,
            total: image.len(),
            image,
        };
        db.transaction(|db| baseline.marker(db))
            .map_err(unavailable)?;
        db.flusher()().map_err(unavailable)?;
        Ok(baseline)
    }

    pub(super) fn declaration(&self) -> Option<&Bootstrap> {
        self.declaration.as_ref()
    }

    pub(super) fn completed_marker(&self, db: &Db) -> anyhow::Result<()> {
        self.write_marker(db, true, self.total, self.total, &[])
    }

    pub(super) fn completed(&mut self) {
        self.complete = true;
        self.received = self.total;
        self.image.clear();
    }

    pub(super) fn pending(&self) -> bool {
        !self.complete
    }

    pub(super) fn source(&self) -> Option<u64> {
        if self.complete {
            None
        } else {
            self.declaration.as_ref().map(|d| d.source_node)
        }
    }

    /// Caller subtracts GroupStore framing and proposal context from actual log.entry_room().
    pub(super) fn proposal(&self, entry_room: usize) -> Result<Option<Vec<u8>>, Refusal> {
        if self.complete {
            return Ok(None);
        }
        if !self.source {
            return Err(Refusal::NotLeader {
                leader: self.source(),
            });
        }
        let declaration = self
            .declaration
            .as_ref()
            .ok_or_else(|| conflict("pending declaration is missing"))?;
        let limit = entry_room.min(super::COMMAND_BYTES);
        let chunk_bytes = limit
            .checked_sub(FRAMING)
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                api::invalid(
                    "baseline entry room",
                    "no room for image bytes after framing",
                )
            })?;
        let end = self
            .received
            .checked_add(chunk_bytes)
            .ok_or_else(|| conflict("seed offset overflow"))?
            .min(self.total);
        let image = self
            .image
            .get(self.received..end)
            .filter(|image| !image.is_empty())
            .ok_or_else(|| conflict("source image or cursor is missing"))?
            .to_vec();
        let chunk = Chunk {
            declaration: declaration.clone(),
            offset: u64::try_from(self.received).map_err(unavailable)?,
            total: u64::try_from(self.total).map_err(unavailable)?,
            image,
        };
        let mut bytes = PREFIX.to_vec();
        bytes.extend(postcard::to_allocvec(&chunk).map_err(unavailable)?);
        api::bound("baseline log entry", bytes.len(), limit)?;
        Ok(Some(bytes))
    }

    /// Handles `.v2` seed records. Refuses `.v1` seeds fail-closed before mutation.
    /// Each prefix, cursor, and applied point shares an atomic commit. The final chunk validates
    /// the SHA-256 identity and `amphora.snapshot.v2\0` magic before installing via
    /// `Storage::install_snapshot`, and retries after completion never overwrite later committed
    /// writes.
    pub(super) fn apply_seed(
        &mut self,
        db: &mut Db,
        bytes: &[u8],
        applied_point: AppliedReadPoint,
        replica_marker: &[u8],
        finish: impl FnOnce(&mut Db) -> anyhow::Result<()>,
    ) -> Result<bool, Refusal> {
        if is_legacy_seed(bytes) {
            return Err(api::invalid(
                "baseline seed",
                "legacy amphora.seed.v1 is unsupported; requires amphora.seed.v2",
            ));
        }
        let Some(payload) = bytes.strip_prefix(PREFIX) else {
            return Ok(false);
        };
        api::bound("baseline command", bytes.len(), super::COMMAND_BYTES)?;
        let (chunk, trailing): (Chunk, &[u8]) =
            postcard::take_from_bytes(payload).map_err(unavailable)?;
        if !trailing.is_empty() {
            return Err(api::invalid(
                "baseline seed",
                "trailing bytes after amphora.seed.v2 payload",
            ));
        }
        if self.declaration.as_ref() != Some(&chunk.declaration) {
            return Err(conflict("committed seed differs from durable declaration"));
        }
        let offset = usize::try_from(chunk.offset).map_err(unavailable)?;
        let total = usize::try_from(chunk.total).map_err(unavailable)?;
        api::bound("baseline image", total, image_bytes()?)?;
        let end = offset
            .checked_add(chunk.image.len())
            .ok_or_else(|| conflict("chunk offset overflow"))?;
        if chunk.image.is_empty() || end > total || total == 0 {
            return Err(conflict("invalid seed chunk bounds"));
        }
        // A retry after completion must never overwrite later committed deltas.
        if self.complete {
            db.transaction(finish).map_err(unavailable)?;
            db.flusher()().map_err(unavailable)?;
            return Ok(true);
        }
        if self.total != 0 && self.total != total {
            return Err(conflict("seed total changed"));
        }
        if offset < self.received {
            if end > self.received || self.image.get(offset..end) != Some(chunk.image.as_slice()) {
                return Err(conflict("conflicting repeated seed prefix"));
            }
            db.transaction(finish).map_err(unavailable)?;
            db.flusher()().map_err(unavailable)?;
            return Ok(true);
        }
        if offset != self.received {
            return Err(conflict("seed chunk does not follow committed prefix"));
        }
        let follower_image = if self.source {
            if self.image.get(offset..end) != Some(chunk.image.as_slice()) {
                return Err(conflict("seed chunk differs from retained source"));
            }
            None
        } else {
            let mut image = Vec::with_capacity(end);
            image.extend_from_slice(&self.image);
            image.extend_from_slice(&chunk.image);
            Some(image)
        };
        let image = follower_image.as_deref().unwrap_or(&self.image);
        let complete = end == total;
        if complete {
            if identity(image) != chunk.declaration.source_id {
                return Err(conflict("completed image differs from declared identity"));
            }
            if !image.starts_with(SNAPSHOT_V2_MAGIC) {
                return Err(conflict(
                    "completed seed image lacks amphora.snapshot.v2 magic",
                ));
            }
            let storage = db
                .versioned_storage()
                .ok_or_else(|| unavailable("seed install requires versioned storage"))?;
            storage
                .install_snapshot(
                    Cursor::new(image),
                    Some(applied_point),
                    Some(replica_marker),
                )
                .map_err(unavailable)?;
            db.clear_statement_cache().map_err(unavailable)?;
            db.transaction(|db| {
                finish(db)?;
                self.write_marker(db, true, end, total, &[])
            })
            .map_err(unavailable)?;
            db.flusher()().map_err(unavailable)?;
        } else {
            db.transaction(|db| {
                finish(db)?;
                self.write_marker(db, false, end, total, image)
            })
            .map_err(unavailable)?;
            db.flusher()().map_err(unavailable)?;
        }
        self.received = end;
        self.total = total;
        self.complete = complete;
        if complete {
            self.image.clear();
        } else if let Some(image) = follower_image {
            self.image = image;
        }
        Ok(true)
    }

    pub(super) fn marker(&self, db: &Db) -> anyhow::Result<()> {
        self.write_marker(db, self.complete, self.received, self.total, &self.image)
    }

    fn write_marker(
        &self,
        db: &Db,
        complete: bool,
        received: usize,
        total: usize,
        image: &[u8],
    ) -> anyhow::Result<()> {
        let Some(declaration) = &self.declaration else {
            return Ok(());
        };
        db.exec(TABLE)?;
        db.query(
            "INSERT INTO __amphora_baseline(id,source,identity,complete,received,total,image) VALUES(1,?1,?2,?3,?4,?5,?6) ON CONFLICT(id) DO UPDATE SET source=excluded.source,identity=excluded.identity,complete=excluded.complete,received=excluded.received,total=excluded.total,image=excluded.image",
            [
                Value::from_text(declaration.source_node.to_string()),
                Value::from_slice(&declaration.source_id)?,
                Value::from_i64(i64::from(complete)),
                Value::from_text(received.to_string()),
                Value::from_text(total.to_string()),
                Value::from_slice(image)?,
            ],
            |_| Ok(true),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot_dir_contents(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        let mut files = std::collections::BTreeMap::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(cur) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Ok(bytes) = std::fs::read(&path) {
                        files.insert(path, bytes);
                    }
                }
            }
        }
        files
    }

    /// QB.1 (lane constants-20): a chunk's framing is its encoding's most, derived.
    #[test]
    fn a_seed_chunks_framing_is_its_encodings_most() {
        let chunk = Chunk {
            declaration: Bootstrap {
                source_node: u64::MAX,
                source_id: [0xff; 32],
            },
            offset: u64::MAX,
            total: u64::MAX,
            image: vec![0xab; 1000],
        };
        let mut bytes = PREFIX.to_vec();
        bytes.extend(postcard::to_allocvec(&chunk).unwrap());
        assert_eq!(bytes.len(), FRAMING - (super::super::U64_MOST - 2) + 1000);
        assert!(bytes.len() <= FRAMING + 1000);
    }

    fn source(db: &mut Db) -> Bootstrap {
        // Include deterministic incompressible payload so the LZ4 `.v2` snapshot spans multiple
        // 4 KiB seed chunks and exercises resumable chunked bootstrap.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut blob = vec![0u8; 9_000];
        for b in &mut blob {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *b = (state & 0xff) as u8;
        }
        db.exec("CREATE TABLE retained(value TEXT, pad BLOB)")
            .unwrap();
        db.query(
            "INSERT INTO retained(value, pad) VALUES ('unchanged base', ?1)",
            [Value::from_slice(&blob).unwrap()],
            |_| Ok(true),
        )
        .unwrap();
        db.flusher()().unwrap();
        Bootstrap {
            source_node: 1,
            source_id: identity(&capture(db).unwrap()),
        }
    }

    /// U15/CP-T1.8: pre-import inspection cannot create or alter the source database.
    #[test]
    fn source_inspection_is_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("inspect.db");
        assert!(!is_replica(&path).unwrap());
        assert!(!path.exists());
        let mut db = Db::open_versioned(&path).unwrap();
        source(&mut db);
        drop(db);
        let vdir = versioned_dir(&path);
        let before = snapshot_dir_contents(&vdir);
        assert!(!is_replica(&path).unwrap());
        let declaration = inspect_source(&path, 1).unwrap();
        assert_eq!(snapshot_dir_contents(&vdir), before);
        let mut db = Db::open_versioned(&path).unwrap();
        Baseline::open(&mut db, 1, Some(declaration), false, None).unwrap();
        drop(db);
        let before = snapshot_dir_contents(&vdir);
        assert!(is_replica(&path).unwrap());
        assert_eq!(snapshot_dir_contents(&vdir), before);
    }

    /// U15/CP-T1.8: explicit identity, nonempty follower refusal and deterministic restart retry.
    #[test]
    fn source_identity_and_restart_fences() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.db");
        let mut db = Db::open_versioned(&path).unwrap();
        let declaration = source(&mut db);
        assert!(matches!(
            Baseline::open(&mut db, 1, None, false, None),
            Err(Refusal::Fenced(_))
        ));
        assert!(matches!(
            Baseline::open(&mut db, 2, Some(declaration.clone()), false, None),
            Err(Refusal::Fenced(_))
        ));
        let baseline = Baseline::open(&mut db, 1, Some(declaration.clone()), false, None).unwrap();
        let proposal = baseline.proposal(4096).unwrap().unwrap();
        assert!(proposal.starts_with(PREFIX));
        drop(db);
        let mut db = Db::open_versioned(&path).unwrap();
        let reopened = Baseline::open(&mut db, 1, Some(declaration), false, None).unwrap();
        assert_eq!(proposal, reopened.proposal(4096).unwrap().unwrap());
        assert!(matches!(
            Baseline::open(
                &mut db,
                1,
                Some(Bootstrap {
                    source_node: 1,
                    source_id: [0; 32]
                }),
                false,
                None
            ),
            Err(Refusal::Fenced(_))
        ));
    }

    /// U15/CP-T1.8 + D1: legacy `amphora.seed.v1\0` chunks are refused before mutating state;
    /// `.v2` seeds install identically across three members, resume across restarts, and handle
    /// duplicate final chunks idempotently even after later committed writes.
    #[test]
    fn three_members_install_all_base_pages_before_completion() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Db::open_versioned(&dir.path().join("source.db")).unwrap();
        let declaration = source(&mut db);
        let mut source =
            Baseline::open(&mut db, 1, Some(declaration.clone()), false, None).unwrap();
        let mut followers = Vec::new();
        for node in [2, 3] {
            let path = dir.path().join(format!("{node}.db"));
            let mut db = Db::open_versioned(&path).unwrap();
            let state =
                Baseline::open(&mut db, node, Some(declaration.clone()), false, None).unwrap();
            followers.push((node, path, db, state));
        }

        // Legacy `.v1` seed chunk must fail closed before mutating follower state.
        {
            let (_, _, ref mut db, ref mut state) = followers[0];
            let legacy_err = state.apply_seed(
                db,
                b"amphora.seed.v1\0garbage",
                AppliedReadPoint::default(),
                b"",
                |_| Ok(()),
            );
            assert!(matches!(legacy_err, Err(Refusal::Invalid { .. })));
            assert_eq!(state.received, 0);
        }

        let mut proposals = 0;
        let mut last = Vec::new();
        while source.pending() {
            assert!(proposals < 128);
            let bytes = source.proposal(4096).unwrap().unwrap();
            assert!(bytes.starts_with(PREFIX));
            let step_bytes = 4096 - FRAMING;
            let expected_pending = source.received.checked_add(step_bytes).unwrap() < source.total;
            for (node, _path, db, state) in &mut followers {
                state
                    .apply_seed(db, &bytes, AppliedReadPoint::default(), b"", |_| Ok(()))
                    .unwrap();
                *state = Baseline::open(db, *node, Some(declaration.clone()), true, None).unwrap();
                assert_eq!(state.pending(), expected_pending);
            }
            source
                .apply_seed(
                    &mut db,
                    &bytes,
                    AppliedReadPoint::default(),
                    b"",
                    |_| Ok(()),
                )
                .unwrap();
            last = bytes;
            proposals += 1;
        }
        assert!(proposals > 1);
        for (_, _, db, state) in &mut followers {
            let mut value = String::new();
            db.query("SELECT value FROM retained", [], |row| {
                value = row.get(0)?;
                Ok(false)
            })
            .unwrap();
            assert_eq!(value, "unchanged base");
            db.exec("UPDATE retained SET value='later delta'").unwrap();
            state
                .apply_seed(db, &last, AppliedReadPoint::default(), b"", |_| Ok(()))
                .unwrap();
            db.query("SELECT value FROM retained", [], |row| {
                value = row.get(0)?;
                Ok(false)
            })
            .unwrap();
            assert_eq!(value, "later delta");
        }
    }

    /// U15/CP-T1.8: seed finalization recreates product metadata, gates SQL, fences images and
    /// deltas, and survives a restart between committed chunks on all three machines.
    #[test]
    fn machine_seed_gates_sql_and_snapshot_identity() {
        use hyper_durable::{EntryRef, StateMachine};
        use hyper_raft::proto::{ConfState, EntryType};
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("machine-1.db");
        let mut db = Db::open_versioned(&source_path).unwrap();
        source(&mut db);
        drop(db);
        let declaration = inspect_source(&source_path, 1).unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let open = |node| {
            let path = dir.path().join(format!("machine-{node}.db"));
            let owner = crate::database::Owned::unbudgeted(
                std::sync::Arc::new(crate::database::exclusive_file(&path).unwrap()),
                None,
            );
            super::super::Machine::open_with_owner(
                &path,
                conf.clone(),
                owner,
                node,
                Some(declaration.clone()),
                false,
            )
            .unwrap()
        };
        let mut machines: Vec<_> = (1..=3).map(open).collect();
        let mut index = 1;
        while machines[0].bootstrap_pending() {
            assert!(index < 128);
            let mut evaluated = false;
            assert!(
                machines[0]
                    .prepare(|_| {
                        evaluated = true;
                        Ok(())
                    })
                    .is_err()
            );
            assert!(!evaluated);
            let bytes = machines[0].prepare_bootstrap(4096).unwrap().unwrap();
            for machine in &mut machines {
                let mut answers = Vec::new();
                machine
                    .apply(
                        &EntryRef {
                            index,
                            term: 1,
                            kind: EntryType::EntryNormal,
                            context: b"seed",
                            data: &bytes,
                        },
                        &mut answers,
                    )
                    .unwrap();
                assert!(answers[0].result.is_ok());
            }
            if index == 1 {
                drop(machines);
                machines = (1..=3).map(open).collect();
                assert!(machines.iter().all(|m| m.bootstrap_pending()));
            }
            index += 1;
        }
        let (delta, _) = machines[0]
            .prepare(|sql| {
                sql.execute_batch(
                    "CREATE TABLE later(value TEXT); INSERT INTO later VALUES('delta')",
                )?;
                Ok(())
            })
            .unwrap();
        let bytes = delta.encode().unwrap();
        for machine in &mut machines {
            machine
                .apply(
                    &EntryRef {
                        index,
                        term: 1,
                        kind: EntryType::EntryNormal,
                        context: b"delta",
                        data: &bytes,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            let value: String = machine
                .read(|sql| {
                    Ok(sql.query_row("SELECT value FROM retained", [], |row| row.get(0usize))?)
                })
                .unwrap();
            assert_eq!(value, "unchanged base");
        }
        let mut image = Vec::new();
        let (point, configuration) = machines[0].image(&mut image).unwrap();
        let path = dir.path().join("unrelated.db");
        let mut unrelated = super::super::Machine::open(&path, conf).unwrap();
        assert!(unrelated.install(&image, point, &configuration).is_err());
        assert!(
            unrelated
                .apply(
                    &EntryRef {
                        index,
                        term: 1,
                        kind: EntryType::EntryNormal,
                        context: b"wrong-base",
                        data: &bytes
                    },
                    &mut Vec::new()
                )
                .is_err()
        );
        assert_eq!(unrelated.durable().index, 0);
    }
}
