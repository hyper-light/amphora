//! Integration tests for `RAFT-V7-S2C`: wire-chunked `O(page_size)` streaming Raft snapshots,
//! per-chunk RAM + separate staging disk admission (`AC-MB.1.2`), `1×` physical write
//! amplification, mid-stream cancellation/disconnect/corrupt-chunk/term-jump recovery, and
//! fail-closed rejection of hostile/legacy/truncated/out-of-order/spoofed snapshot frames.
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

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use amphora::database::{AnswerMax, Database};
use amphora::memory::{Charge, Use};
use amphora::replication::ReplicaHandle;
use amphora_api::Refusal;
use amphora_api::replication::ReplicaConfig;
use hyper_raft::wire::Record as _;
use sha2::{Digest, Sha256};

const SNAP_WIRE_MAGIC: &[u8] = b"amphora.snap.chunk.v2\0";
const SNAP_WIRE_VERSION: u8 = 1;
const SNAP_KIND_START: u8 = 1;
const SNAP_KIND_DATA: u8 = 2;
const PAGE_BYTES: u64 = 4096;

/// Serializes tests that temporarily tighten the process-wide `amphora::memory::process()` budget.
static BUDGET_LOCK: Mutex<()> = Mutex::new(());

fn lock_budget() -> MutexGuard<'static, ()> {
    match BUDGET_LOCK.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// RAII guard holding `Use::Sessions` charges so `Use::Images` / `Use::Queues` headroom shrinks to
/// a deterministic tight ceiling, automatically releasing all held bytes on drop (even on panic).
struct BudgetSqueezeGuard {
    _charges: Vec<Charge>,
}

impl BudgetSqueezeGuard {
    fn squeeze_images_room_to(target_room: u64) -> (Self, u64) {
        let budget = amphora::memory::process();
        let mut charges = Vec::new();
        for _ in 0..16 {
            let cur = budget.room(Use::Images).expect("read image room");
            if cur <= target_room.saturating_add(65_536) {
                break;
            }
            let take = cur.saturating_sub(target_room);
            match budget.take(Use::Sessions, take) {
                Ok(charge) => charges.push(charge),
                Err(_) => break,
            }
        }
        let observed = budget.room(Use::Images).expect("read squeezed image room");
        (Self { _charges: charges }, observed)
    }

    fn squeeze_images_room_below(ceiling: u64) -> (Self, u64) {
        let budget = amphora::memory::process();
        let mut charges = Vec::new();
        for _ in 0..32 {
            let cur = budget.room(Use::Images).expect("read image room");
            if cur < ceiling {
                break;
            }
            let take = cur.saturating_sub(ceiling / 2).max(1);
            match budget.take(Use::Sessions, take) {
                Ok(charge) => charges.push(charge),
                Err(_) => {
                    // Take a smaller increment if headroom tightened concurrently.
                    if let Ok(charge) = budget.take(Use::Sessions, (take / 2).max(1)) {
                        charges.push(charge);
                    } else {
                        break;
                    }
                }
            }
        }
        let observed = budget.room(Use::Images).expect("read exhausted image room");
        (Self { _charges: charges }, observed)
    }
}

struct Node {
    id: u64,
    db_path: PathBuf,
    log_path: PathBuf,
    db: Option<Database>,
    handle: Option<ReplicaHandle>,
}

impl Node {
    fn open(dir: &Path, id: u64, voters: &[u64]) -> Self {
        let db_path = dir.join(format!("node-{id}.db"));
        let log_path = dir.join(format!("node-{id}.raft.log"));
        let until = Instant::now() + Duration::from_secs(20);
        let cfg = ReplicaConfig {
            node_id: id,
            voters: voters.to_vec(),
            learners: Vec::new(),
            bootstrap: None,
        };
        let db = Database::open_replicated(&db_path, &log_path, cfg, until)
            .expect("open_replicated must succeed");
        let handle = db.replica().expect("replicated db must expose handle");
        Self {
            id,
            db_path,
            log_path,
            db: Some(db),
            handle: Some(handle),
        }
    }

    fn db(&self) -> &Database {
        self.db.as_ref().expect("node db is open")
    }

    fn handle(&self) -> &ReplicaHandle {
        self.handle.as_ref().expect("node handle is open")
    }

    fn reopen(&mut self, voters: &[u64]) {
        self.handle = None;
        self.db = None;
        let until = Instant::now() + Duration::from_secs(20);
        let cfg = ReplicaConfig {
            node_id: self.id,
            voters: voters.to_vec(),
            learners: Vec::new(),
            bootstrap: None,
        };
        let db = Database::open_replicated(&self.db_path, &self.log_path, cfg, until)
            .expect("reopen replicated db must succeed");
        let handle = db.replica().expect("reopened db must expose handle");
        self.db = Some(db);
        self.handle = Some(handle);
    }

    fn versioned_dir(&self) -> PathBuf {
        let mut s = self.db_path.as_os_str().to_os_string();
        s.push("-versioned");
        PathBuf::from(s)
    }
}

struct Cluster {
    nodes: BTreeMap<u64, Node>,
    partitioned: BTreeSet<u64>,
    peak_images_held: u64,
}

impl Cluster {
    fn open_three(dir: &Path) -> Self {
        let voters = [1u64, 2, 3];
        let mut nodes = BTreeMap::new();
        for id in voters {
            nodes.insert(id, Node::open(dir, id, &voters));
        }
        Self {
            nodes,
            partitioned: BTreeSet::new(),
            peak_images_held: 0,
        }
    }

    fn sample_images_held(&mut self) {
        let held = amphora::memory::process().held(Use::Images);
        if held > self.peak_images_held {
            self.peak_images_held = held;
        }
    }

    fn relay_once_with<F>(&mut self, mut intercept: F) -> usize
    where
        F: FnMut(u64, u64, Vec<u8>) -> Option<Vec<u8>>,
    {
        self.sample_images_held();
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        let mut delivered = 0usize;
        let until = Instant::now() + Duration::from_secs(10);
        for from in ids {
            let outbound = match self.nodes.get(&from).and_then(|n| n.handle.as_ref()) {
                Some(h) => h.drain_all().unwrap_or_default(),
                None => Vec::new(),
            };
            for msg in outbound {
                if self.partitioned.contains(&from) || self.partitioned.contains(&msg.to) {
                    continue;
                }
                let Some(payload) = intercept(from, msg.to, msg.bytes) else {
                    continue;
                };
                if let Some(target) = self.nodes.get(&msg.to).and_then(|n| n.handle.as_ref()) {
                    let _ = target.receive(from, payload, until);
                    delivered += 1;
                }
                self.sample_images_held();
            }
        }
        delivered
    }

    fn relay_once(&mut self) -> usize {
        self.relay_once_with(|_, _, bytes| Some(bytes))
    }

    fn pump_until<P>(&mut self, timeout: Duration, mut pred: P) -> bool
    where
        P: FnMut(&Self) -> bool,
    {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred(self) {
                return true;
            }
            let moved = self.relay_once();
            if moved == 0 {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        pred(self)
    }

    fn elect_leader(&mut self, timeout: Duration) -> u64 {
        let ok = self.pump_until(timeout, |c| {
            c.nodes
                .values()
                .filter(|n| !c.partitioned.contains(&n.id))
                .any(|n| n.handle().status().is_ok_and(|s| s.leader == n.id))
        });
        assert!(ok, "cluster must elect a leader within {timeout:?}");
        let leader = self
            .nodes
            .values()
            .find(|n| {
                !self.partitioned.contains(&n.id)
                    && n.handle().status().is_ok_and(|s| s.leader == n.id)
            })
            .expect("leader present")
            .id;
        // Wait for connected nodes to recognize the leader.
        let converged = self.pump_until(timeout, |c| {
            c.nodes
                .values()
                .filter(|n| !c.partitioned.contains(&n.id))
                .all(|n| n.handle().status().is_ok_and(|s| s.leader == leader))
        });
        assert!(converged, "connected nodes must recognize leader {leader}");
        leader
    }

    fn write_on_leader<F>(&mut self, leader: u64, f: F)
    where
        F: FnOnce(&mut amphora::sql::Connection<'_>) -> anyhow::Result<()> + Send + 'static,
    {
        let db = self.nodes.get(&leader).expect("leader exists").db().clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let until = Instant::now() + Duration::from_secs(30);
            let res = db.call(until, AnswerMax::fixed(), f);
            let _ = tx.send(res);
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        let outcome = loop {
            self.relay_once();
            match rx.try_recv() {
                Ok(res) => break res,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    assert!(
                        Instant::now() < deadline,
                        "write_on_leader timed out waiting for commit"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    panic!("write_on_leader worker disconnected");
                }
            }
        };
        worker.join().expect("write worker join");
        outcome.expect("leader write must commit");
    }

    fn partition(&mut self, id: u64) {
        self.partitioned.insert(id);
        let others: Vec<u64> = self.nodes.keys().copied().filter(|&n| n != id).collect();
        for other in others {
            if let Some(h) = self.nodes.get(&other).and_then(|n| n.handle.as_ref()) {
                let _ = h.peer_disconnected(id);
            }
            if let Some(h) = self.nodes.get(&id).and_then(|n| n.handle.as_ref()) {
                let _ = h.peer_disconnected(other);
            }
        }
    }

    fn heal(&mut self, id: u64) {
        self.partitioned.remove(&id);
    }

    fn applied_index(&self, id: u64) -> u64 {
        self.nodes
            .get(&id)
            .expect("node exists")
            .handle()
            .status()
            .expect("status")
            .applied
    }
}

fn read_current_gen(versioned_dir: &Path) -> Option<String> {
    match std::fs::read_to_string(versioned_dir.join("CURRENT")) {
        Ok(text) => Some(text.trim().to_string()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => panic!("read CURRENT: {err:?}"),
    }
}

fn expected_gens(current: &Option<String>) -> Vec<String> {
    match current {
        Some(gen_name) => vec![gen_name.clone()],
        None => Vec::new(),
    }
}

fn list_gen_dirs(versioned_dir: &Path) -> Vec<String> {
    let mut dirs: Vec<String> = std::fs::read_dir(versioned_dir)
        .expect("read versioned dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| name.starts_with("gen-"))
        .collect();
    dirs.sort();
    dirs
}

fn has_any_snap_files(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if has_any_snap_files(&path) {
                return true;
            }
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with(".snap") || n.contains(".snap."))
        {
            return true;
        }
    }
    false
}

fn wait_for_zero_leaked_gens(
    versioned_dir: &Path,
    expected_len: usize,
    timeout: Duration,
) -> Vec<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let gens = list_gen_dirs(versioned_dir);
        if gens.len() == expected_len || Instant::now() >= deadline {
            return gens;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn wait_for_zero_images_held(timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    loop {
        let held = amphora::memory::process().held(Use::Images);
        if held == 0 || Instant::now() >= deadline {
            return held;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn snap_wire_kind(bytes: &[u8]) -> Option<u8> {
    if !bytes.starts_with(SNAP_WIRE_MAGIC) || bytes.len() < SNAP_WIRE_MAGIC.len() + 2 {
        return None;
    }
    Some(bytes[SNAP_WIRE_MAGIC.len() + 1])
}

fn snap_wire_header(bytes: &[u8]) -> Option<(u64, u64, u64, u64)> {
    if !bytes.starts_with(SNAP_WIRE_MAGIC) || bytes.len() < 56 {
        return None;
    }
    let from = u64::from_le_bytes(bytes[24..32].try_into().ok()?);
    let to = u64::from_le_bytes(bytes[32..40].try_into().ok()?);
    let term = u64::from_le_bytes(bytes[40..48].try_into().ok()?);
    let stream_id = u64::from_le_bytes(bytes[48..56].try_into().ok()?);
    Some((from, to, term, stream_id))
}

fn build_data_frame(
    from: u64,
    to: u64,
    term: u64,
    stream_id: u64,
    seq: u64,
    is_final: bool,
    payload: &[u8],
) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(payload).into();
    let mut out = Vec::new();
    out.extend_from_slice(SNAP_WIRE_MAGIC);
    out.push(SNAP_WIRE_VERSION);
    out.push(SNAP_KIND_DATA);
    out.extend_from_slice(&from.to_le_bytes());
    out.extend_from_slice(&to.to_le_bytes());
    out.extend_from_slice(&term.to_le_bytes());
    out.extend_from_slice(&stream_id.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.push(u8::from(is_final));
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&digest);
    out.extend_from_slice(payload);
    let checksum = Sha256::digest(&out);
    out.extend_from_slice(&checksum[..8]);
    out
}

/// Done When #1 (`RAFT-V7-S2C` + `AC-MB.1.2`):
/// A database snapshot strictly LARGER than `memory_budget` (with multi-page uncompressible BLOBs
/// and multi-table rows) streams cleanly from leader to lagging follower with bounded `O(page_size)`
/// peak charged RAM (`peak < memory_budget`), verified `1×` physical write amplification, `0` leaked
/// budget bytes, `0` leaked staging directories, and byte-for-byte data parity across reopen.
#[test]
fn streaming_snapshot_larger_than_memory_budget_with_multipage_blobs_and_1x_write_amp() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let leader = cluster.elect_leader(Duration::from_secs(15));
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower id");

    // Seed initial schema replicated across all 3 nodes.
    cluster.write_on_leader(leader, |c| {
        c.execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, tag TEXT NOT NULL, body BLOB NOT NULL); \
             CREATE TABLE notes(id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL, note TEXT NOT NULL); \
             INSERT INTO items VALUES (0, 'seed', randomblob(16384)); \
             INSERT INTO notes VALUES (0, 0, 'seed-note');",
        )?;
        Ok(())
    });
    let seed_idx = cluster.applied_index(leader);
    assert!(
        cluster.pump_until(Duration::from_secs(10), |c| c.applied_index(follower)
            >= seed_idx),
        "follower must replicate seed before partition"
    );

    // Partition follower while leader accumulates > 3.6 MiB of uncompressible multi-page BLOBs.
    cluster.partition(follower);
    const TOTAL_ROWS: i64 = 110;
    const BATCH_ROWS: i64 = 10;
    for batch_start in (1..=TOTAL_ROWS).step_by(BATCH_ROWS as usize) {
        let batch_end = (batch_start + BATCH_ROWS - 1).min(TOTAL_ROWS);
        cluster.write_on_leader(leader, move |c| {
            for id in batch_start..=batch_end {
                let tag = format!("row-{id:04}");
                let note = format!("note-for-{id:04}");
                c.execute(
                    "INSERT INTO items(id, tag, body) VALUES (?1, ?2, randomblob(36864))",
                    amphora::sql::params![id, tag.as_str()],
                )?;
                c.execute(
                    "INSERT INTO notes(id, item_id, note) VALUES (?1, ?2, ?3)",
                    amphora::sql::params![id, id, note.as_str()],
                )?;
            }
            Ok(())
        });
    }

    // Record exact row count and SHA-256 over every (id, tag, body) on leader to verify 100% parity.
    let hash_items = |db: &Database| -> (i64, [u8; 32]) {
        db.query_local(Instant::now() + Duration::from_secs(15), |c| {
            let mut stmt = c.prepare("SELECT id, tag, body FROM items ORDER BY id")?;
            let mut rows = stmt.query([])?;
            let mut hasher = Sha256::new();
            let mut count = 0i64;
            while let Some(row) = rows.next()? {
                let id: i64 = row.get(0usize)?;
                let tag: String = row.get(1usize)?;
                let body: Vec<u8> = row.get(2usize)?;
                hasher.update(id.to_le_bytes());
                hasher.update((tag.len() as u64).to_le_bytes());
                hasher.update(tag.as_bytes());
                hasher.update((body.len() as u64).to_le_bytes());
                hasher.update(&body);
                count += 1;
            }
            let digest: [u8; 32] = hasher.finalize().into();
            Ok((count, digest))
        })
        .expect("read items digest")
    };
    let (expected_count, expected_digest) =
        hash_items(cluster.nodes.get(&leader).expect("leader").db());
    assert_eq!(expected_count, TOTAL_ROWS + 1);

    // Tighten process memory_budget so Use::Images room is ~2 MiB — strictly SMALLER than the
    // > 3.6 MiB logical snapshot we are about to compact and stream!
    let target_budget_room: u64 = 2 * 1024 * 1024;
    let (_squeeze_guard, observed_budget_room) =
        BudgetSqueezeGuard::squeeze_images_room_to(target_budget_room);
    assert!(
        observed_budget_room <= target_budget_room + 128 * 1024,
        "squeezed budget room ({observed_budget_room} B) must be tight (~2 MiB)"
    );

    // Compact leader's Raft log under tight memory_budget (must NOT refuse with 53200 / TooLarge!).
    // Ongaro auto-compaction may already have compacted during the >3.6 MiB write loop; write one
    // post-squeeze sentinel update so compact_log exercises compaction under the tight 2 MiB budget
    // and a follow-up update guarantees the async compaction WAL Write { start } has settled on
    // disk before we heal the follower.
    cluster.write_on_leader(leader, |c| {
        c.execute("UPDATE notes SET note = 'post-squeeze' WHERE id = 0", [])?;
        Ok(())
    });
    let _compacted = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .compact_log(0, Instant::now() + Duration::from_secs(15))
        .expect("leader compaction must succeed when DB > memory_budget");
    cluster.write_on_leader(leader, |c| {
        c.execute("UPDATE notes SET note = 'post-compact' WHERE id = 0", [])?;
        Ok(())
    });
    let target_idx = cluster.applied_index(leader);

    // Reconnect lagging follower and stream the full snapshot under the tight memory budget.
    cluster.peak_images_held = 0;
    cluster.heal(follower);
    let caught_up = cluster.pump_until(Duration::from_secs(30), |c| {
        c.applied_index(follower) >= target_idx
            && c.nodes
                .get(&leader)
                .expect("leader")
                .handle()
                .snapshot_stats()
                .outbound_completed
                >= 1
            && c.nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .snapshot_stats()
                .inbound_completed
                >= 1
    });
    assert!(
        caught_up,
        "follower must install full streaming snapshot > memory_budget and catch up to index {target_idx}"
    );

    let leader_stats = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .snapshot_stats();
    let follower_stats = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .snapshot_stats();

    // Proof 1: Snapshot was strictly LARGER than memory_budget and transferred in many chunks.
    assert!(
        leader_stats.outbound_bytes > observed_budget_room,
        "snapshot bytes ({}) MUST be strictly larger than memory_budget room ({observed_budget_room})",
        leader_stats.outbound_bytes
    );
    assert_eq!(follower_stats.inbound_bytes, leader_stats.outbound_bytes);
    assert!(
        leader_stats.outbound_chunks > 10,
        "snapshot must stream across multiple bounded chunks, got {}",
        leader_stats.outbound_chunks
    );
    assert_eq!(follower_stats.inbound_chunks, leader_stats.outbound_chunks);

    // Proof 2: Bounded O(page_size)/single-chunk peak charged RAM strictly < memory_budget and < snapshot_bytes.
    assert!(
        leader_stats.peak_chunk_ram_bytes > 0
            && leader_stats.peak_chunk_ram_bytes < observed_budget_room
            && leader_stats.peak_chunk_ram_bytes < leader_stats.outbound_bytes / 10,
        "leader peak chunk RAM ({}) must be bounded O(chunk_size), << budget ({observed_budget_room}) and << snapshot ({})",
        leader_stats.peak_chunk_ram_bytes,
        leader_stats.outbound_bytes
    );
    assert!(
        follower_stats.peak_chunk_ram_bytes > 0
            && follower_stats.peak_chunk_ram_bytes < observed_budget_room
            && follower_stats.peak_chunk_ram_bytes < follower_stats.inbound_bytes / 10,
        "follower peak chunk RAM ({}) must be bounded O(chunk_size), << budget ({observed_budget_room}) and << snapshot ({})",
        follower_stats.peak_chunk_ram_bytes,
        follower_stats.inbound_bytes
    );
    assert!(
        cluster.peak_images_held < observed_budget_room,
        "sampled live Use::Images peak ({}) must stay strictly below memory_budget ({observed_budget_room})",
        cluster.peak_images_held
    );

    // Proof 3: Zero leaked budget bytes post-transfer.
    let leaked_ram = wait_for_zero_images_held(Duration::from_secs(5));
    assert_eq!(
        leaked_ram, 0,
        "zero Use::Images bytes may leak after transfer"
    );

    // Proof 4: Verified 1x physical write amplification via engine page counters + disk layout.
    assert!(
        follower_stats.last_installed_pages_written > 0
            && follower_stats.last_installed_allocated_pages > 0,
        "installed page write counters must be populated: {follower_stats:?}"
    );
    assert_eq!(
        follower_stats.last_installed_pages_written, follower_stats.last_installed_allocated_pages,
        "1x write amp: DiskFreshTreeBuilder must write each allocated page exactly once"
    );
    let follower_vdir = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .versioned_dir();
    assert!(
        !has_any_snap_files(&follower_vdir),
        "1x write amp: streaming install must NEVER write an intermediate .snap file to disk"
    );
    let gens = wait_for_zero_leaked_gens(&follower_vdir, 1, Duration::from_secs(5));
    assert_eq!(
        gens.len(),
        1,
        "only the active generation may remain after install, found {gens:?}"
    );
    let data_file = follower_vdir.join(&gens[0]).join("data");
    let data_file_bytes = std::fs::metadata(&data_file)
        .expect("active gen data file metadata")
        .len();
    let expected_pages_bytes = follower_stats.last_installed_allocated_pages * PAGE_BYTES;
    assert!(
        data_file_bytes <= expected_pages_bytes.saturating_add(64 * PAGE_BYTES),
        "1x disk footprint: gen data file ({data_file_bytes} B) must match allocated pages ({expected_pages_bytes} B), never 2x"
    );

    // Release memory squeeze so normal queries/reopen run cleanly.
    drop(_squeeze_guard);

    // Proof 5: Exact row & multi-page BLOB parity on follower (live AND after reopen).
    let check_follower_parity = |db: &Database| {
        let (actual_count, actual_digest) = hash_items(db);
        assert_eq!(actual_count, expected_count, "follower item count mismatch");
        assert_eq!(
            actual_digest, expected_digest,
            "follower multi-page BLOB parity mismatch"
        );

        let note_count: i64 = db
            .query_local(Instant::now() + Duration::from_secs(15), |c| {
                Ok(c.query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0usize))?)
            })
            .expect("query follower notes");
        assert_eq!(note_count, TOTAL_ROWS + 1);
    };

    check_follower_parity(cluster.nodes.get(&follower).expect("follower").db());
    cluster
        .nodes
        .get_mut(&follower)
        .expect("follower")
        .reopen(&[1, 2, 3]);
    check_follower_parity(cluster.nodes.get(&follower).expect("follower").db());
}

/// Done When #2 (`AC-MB.1.2`):
/// Deterministic refusal when chunk RAM budget or staging disk room is exhausted, with `0` leaked
/// budget bytes, `0` leaked `gen-*` staging directories, and clean recovery once room is restored.
#[test]
fn streaming_snapshot_chunk_ram_and_staging_disk_exhaustion_refuse_deterministically() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let leader = cluster.elect_leader(Duration::from_secs(15));
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower id");

    cluster.write_on_leader(leader, |c| {
        c.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, body BLOB NOT NULL); \
             INSERT INTO t VALUES (0, randomblob(4096));",
        )?;
        Ok(())
    });
    let seed_idx = cluster.applied_index(leader);
    assert!(
        cluster.pump_until(Duration::from_secs(10), |c| c.applied_index(follower)
            >= seed_idx)
    );
    let follower_vdir = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .versioned_dir();
    let gen_before = read_current_gen(&follower_vdir);

    cluster.partition(follower);
    cluster.write_on_leader(leader, |c| {
        for id in 1..=12i64 {
            c.execute("INSERT INTO t VALUES (?1, randomblob(32768))", [id])?;
        }
        Ok(())
    });

    // Part A: Leader staging disk budget exhausted -> deterministic TooLarge refusal.
    cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .set_snapshot_disk_budget(8192, Instant::now() + Duration::from_secs(10))
        .expect("set tight staging disk budget");
    let disk_err = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .compact_log(0, Instant::now() + Duration::from_secs(10))
        .expect_err("compact_log must refuse when staging disk room < snapshot size");
    assert!(
        matches!(disk_err, Refusal::TooLarge { .. }),
        "expected Refusal::TooLarge on staging disk exhaustion, got {disk_err:?}"
    );
    assert_eq!(amphora::memory::process().held(Use::Images), 0);

    // Restore leader staging disk room.
    cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .set_snapshot_disk_budget(64 << 20, Instant::now() + Duration::from_secs(10))
        .expect("restore staging disk budget");

    // Part B: Chunk RAM exhausted below MIN_CHUNK_RAM_BYTES (~8 KiB) -> deterministic TooLarge.
    {
        let (_ram_guard, squeezed) = BudgetSqueezeGuard::squeeze_images_room_below(6144);
        assert!(
            squeezed < 6144,
            "must squeeze Use::Images room below MIN_CHUNK_RAM_BYTES, got {squeezed}"
        );
        let ram_err = cluster
            .nodes
            .get(&leader)
            .expect("leader")
            .handle()
            .compact_log(0, Instant::now() + Duration::from_secs(10))
            .expect_err("compact_log must refuse when chunk RAM room < MIN_CHUNK_RAM_BYTES");
        assert!(
            matches!(ram_err, Refusal::TooLarge { .. }),
            "expected Refusal::TooLarge on chunk RAM exhaustion, got {ram_err:?}"
        );
    }
    assert_eq!(wait_for_zero_images_held(Duration::from_secs(5)), 0);

    // Part C: Leader compacts cleanly, but follower staging disk budget is exhausted ->
    // follower refuses Frame::Start BEFORE CURRENT swap, leaks 0 gens & 0 budget bytes, then
    // succeeds once staging disk budget is restored.
    assert!(
        cluster
            .nodes
            .get(&leader)
            .expect("leader")
            .handle()
            .compact_log(0, Instant::now() + Duration::from_secs(15))
            .expect("leader compaction must succeed")
    );
    // Commit one small sentinel write on the connected quorum so leader's async compaction
    // Write { start } finishes flushing and truncates the partitioned follower's missing entries
    // before we heal the follower (event-driven settle, zero wall-clock sleep).
    cluster.write_on_leader(leader, |c| {
        c.execute("INSERT INTO t VALUES (99, zeroblob(64))", [])?;
        Ok(())
    });
    let target_idx = cluster.applied_index(leader);
    cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .set_snapshot_disk_budget(8192, Instant::now() + Duration::from_secs(10))
        .expect("set tight follower staging disk budget");

    cluster.heal(follower);
    let rejected = cluster.pump_until(Duration::from_secs(15), |c| {
        c.nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .snapshot_stats()
            .inbound_rejected
            >= 1
    });
    assert!(
        rejected,
        "follower must reject streaming snapshot when staging disk room is exhausted"
    );
    assert_eq!(read_current_gen(&follower_vdir), gen_before);
    let expected_before_gens = expected_gens(&gen_before);
    assert_eq!(
        wait_for_zero_leaked_gens(
            &follower_vdir,
            expected_before_gens.len(),
            Duration::from_secs(5),
        ),
        expected_before_gens
    );
    assert_eq!(wait_for_zero_images_held(Duration::from_secs(5)), 0);

    // Restore follower staging disk room and confirm retry installs cleanly via streaming snapshot.
    cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .set_snapshot_disk_budget(64 << 20, Instant::now() + Duration::from_secs(10))
        .expect("restore follower staging disk budget");
    let recovered = cluster.pump_until(Duration::from_secs(20), |c| {
        c.applied_index(follower) >= target_idx
            && c.nodes
                .get(&leader)
                .expect("leader")
                .handle()
                .snapshot_stats()
                .outbound_completed
                >= 1
            && c.nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .snapshot_stats()
                .inbound_completed
                >= 1
    });
    assert!(
        recovered,
        "follower must catch up once staging disk budget is restored"
    );
    assert_eq!(wait_for_zero_images_held(Duration::from_secs(5)), 0);
    assert_eq!(
        wait_for_zero_leaked_gens(&follower_vdir, 1, Duration::from_secs(5)).len(),
        1
    );
}

/// Done When #3:
/// Mid-stream cancellation (peer disconnect, corrupt chunk payload/digest, and leader step-down /
/// term jump) leaves `0` leaked `gen-*` staging dirs, `0` leaked `Budget` bytes, preserves the
/// follower's prior healthy generation intact, and recovers cleanly on subsequent snapshot retry.
#[test]
fn streaming_snapshot_midstream_disconnect_corrupt_chunk_and_term_jump_cleanup_and_retry() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let leader = cluster.elect_leader(Duration::from_secs(15));
    let peers: Vec<u64> = [1u64, 2, 3]
        .into_iter()
        .filter(|&id| id != leader)
        .collect();
    let healthy_peer = peers[0];
    let follower = peers[1];

    // Establish healthy baseline replicated to all 3 nodes.
    cluster.write_on_leader(leader, |c| {
        c.execute_batch(
            "CREATE TABLE state(id INTEGER PRIMARY KEY, label TEXT NOT NULL, blob BLOB NOT NULL); \
             INSERT INTO state VALUES (1, 'baseline-intact', zeroblob(4096));",
        )?;
        Ok(())
    });
    let baseline_idx = cluster.applied_index(leader);
    assert!(cluster.pump_until(Duration::from_secs(10), |c| {
        c.applied_index(healthy_peer) >= baseline_idx && c.applied_index(follower) >= baseline_idx
    }));
    let follower_vdir = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .versioned_dir();
    let baseline_gen = read_current_gen(&follower_vdir);

    // Partition follower, grow DB to ~750 KiB (> 11 chunks), and compact leader.
    cluster.partition(follower);
    for id in 2..=25i64 {
        cluster.write_on_leader(leader, move |c| {
            c.execute(
                "INSERT INTO state VALUES (?1, ?2, randomblob(32768))",
                amphora::sql::params![id, format!("after-{id}")],
            )?;
            Ok(())
        });
    }
    let target_idx = cluster.applied_index(leader);
    assert!(cluster.pump_until(Duration::from_secs(10), |c| {
        c.applied_index(healthy_peer) >= target_idx
    }));
    assert!(
        cluster
            .nodes
            .get(&leader)
            .expect("leader")
            .handle()
            .compact_log(0, Instant::now() + Duration::from_secs(15))
            .expect("leader compaction")
    );

    let assert_baseline_preserved = |cluster: &Cluster| {
        assert_eq!(
            read_current_gen(&follower_vdir),
            baseline_gen,
            "CURRENT must stay untouched after aborted snapshot"
        );
        let expected_baseline_gens = expected_gens(&baseline_gen);
        let gens = wait_for_zero_leaked_gens(
            &follower_vdir,
            expected_baseline_gens.len(),
            Duration::from_secs(5),
        );
        assert_eq!(
            gens, expected_baseline_gens,
            "zero leaked staging gen-* dirs"
        );
        assert_eq!(
            wait_for_zero_images_held(Duration::from_secs(5)),
            0,
            "zero leaked Use::Images bytes"
        );
        cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .db()
            .query_local(Instant::now() + Duration::from_secs(10), |c| {
                let label: String =
                    c.query_row("SELECT label FROM state WHERE id = 1", [], |r| {
                        r.get(0usize)
                    })?;
                assert_eq!(label, "baseline-intact");
                Ok(())
            })
            .expect("read baseline row on follower");
    };

    // Subcase A: Mid-stream peer disconnect after >= 2 chunks received.
    let follower_handle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    cluster.heal(follower);
    let mut disconnected = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !disconnected {
        cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                let in_chunks = follower_handle.snapshot_stats().inbound_chunks;
                if in_chunks >= 2 {
                    disconnected = true;
                    return None;
                }
            }
            Some(bytes)
        });
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        disconnected,
        "must observe >= 2 streaming data chunks before disconnect"
    );
    cluster.partition(follower);
    // Let both leader and follower process peer_disconnected and clean up workers/staging dirs.
    let cleaned_disconnect = cluster.pump_until(Duration::from_secs(10), |c| {
        c.nodes
            .get(&leader)
            .expect("leader")
            .handle()
            .snapshot_stats()
            .outbound_cancelled
            >= 1
            && c.nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .snapshot_stats()
                .inbound_cancelled
                >= 1
            && amphora::memory::process().held(Use::Images) == 0
    });
    assert!(
        cleaned_disconnect,
        "disconnect must cancel both ends and free RAM"
    );
    assert_baseline_preserved(&cluster);

    // Subcase B: Corrupt a byte in a mid-stream Data chunk -> follower rejects & aborts cleanly.
    cluster.heal(follower);
    let mut corrupted = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut seen_data_for_corrupt = 0u64;
    while Instant::now() < deadline && !corrupted {
        cluster.relay_once_with(|from, to, mut bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                seen_data_for_corrupt += 1;
                if seen_data_for_corrupt == 2 {
                    let mid = bytes.len() / 2;
                    bytes[mid] ^= 0xFF;
                    corrupted = true;
                }
            }
            Some(bytes)
        });
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(corrupted, "must intercept and corrupt chunk 2 in flight");
    // Partition after delivering the corrupt chunk so we inspect cleanup before auto-retry starts.
    cluster.partition(follower);
    let rejected_corrupt = cluster.pump_until(Duration::from_secs(10), |c| {
        c.nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .snapshot_stats()
            .inbound_rejected
            >= 1
            && amphora::memory::process().held(Use::Images) == 0
    });
    assert!(
        rejected_corrupt,
        "corrupt chunk must be rejected with zero leaked RAM"
    );
    assert_baseline_preserved(&cluster);

    // Subcase C: Term jump / leader step-down mid-stream.
    let cancel_before_transfer = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .snapshot_stats()
        .outbound_cancelled;
    cluster.heal(follower);
    let mut data_seen = 0u64;
    let mut paused_for_transfer = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !paused_for_transfer {
        cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                data_seen += 1;
                if data_seen >= 2 {
                    paused_for_transfer = true;
                    return None;
                }
            }
            Some(bytes)
        });
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        paused_for_transfer,
        "must enter mid-stream before transferring lead"
    );
    // Partition follower briefly while transferring leadership to healthy_peer so the old leader
    // steps down mid-stream cleanly without finishing transfer to follower first.
    cluster.partitioned.insert(follower);
    let old_leader_handle = cluster.nodes.get(&leader).expect("leader").handle().clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let transfer_thread = std::thread::spawn(move || {
        let res =
            old_leader_handle.transfer(healthy_peer, Instant::now() + Duration::from_secs(15));
        let _ = tx.send(res);
    });
    let transferred = cluster.pump_until(Duration::from_secs(15), |c| {
        c.nodes
            .get(&healthy_peer)
            .expect("healthy_peer")
            .handle()
            .status()
            .is_ok_and(|s| s.leader == healthy_peer)
    });
    assert!(
        transferred,
        "leadership must transfer to peer {healthy_peer}"
    );
    let _ = rx.recv_timeout(Duration::from_secs(5));
    let _ = transfer_thread.join();

    // Old leader must cancel its in-flight outbound stream on step-down.
    let old_leader_cancelled = cluster.pump_until(Duration::from_secs(10), |c| {
        c.nodes
            .get(&leader)
            .expect("old leader")
            .handle()
            .snapshot_stats()
            .outbound_cancelled
            > cancel_before_transfer
    });
    assert!(
        old_leader_cancelled,
        "old leader must cancel outbound snapshot on term jump / step-down"
    );

    // Subcase D: Heal follower and prove subsequent recovery (under new leader) installs cleanly!
    assert!(
        cluster
            .nodes
            .get(&healthy_peer)
            .expect("new leader")
            .handle()
            .compact_log(0, Instant::now() + Duration::from_secs(15))
            .expect("new leader compact_log")
    );
    cluster.write_on_leader(healthy_peer, |c| {
        c.execute("UPDATE state SET label = 'recovered' WHERE id = 1", [])?;
        Ok(())
    });
    let target_idx = cluster.applied_index(healthy_peer);
    cluster.heal(follower);
    let recovered = cluster.pump_until(Duration::from_secs(25), |c| {
        c.applied_index(follower) >= target_idx
            && c.nodes
                .get(&healthy_peer)
                .expect("new leader")
                .handle()
                .snapshot_stats()
                .outbound_completed
                >= 1
            && c.nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .snapshot_stats()
                .inbound_completed
                >= 1
    });
    assert!(
        recovered,
        "follower must recover and catch up to {target_idx} after disconnect + corrupt + term jump"
    );
    assert_eq!(wait_for_zero_images_held(Duration::from_secs(5)), 0);
    assert_eq!(
        wait_for_zero_leaked_gens(&follower_vdir, 1, Duration::from_secs(5)).len(),
        1
    );
    let total_rows: i64 = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .db()
        .query_local(Instant::now() + Duration::from_secs(10), |c| {
            Ok(c.query_row("SELECT COUNT(*) FROM state", [], |r| r.get(0usize))?)
        })
        .expect("count recovered rows");
    assert_eq!(total_rows, 25);
}

/// Done When #4:
/// Hostile / legacy / malformed snapshot streams (`.v1` magic, untagged bytes, out-of-order `Data`,
/// truncated v2 stream with valid checksum/digest, and spoofed raw empty `MsgSnapshot`) MUST fail
/// closed BEFORE `CURRENT` swap with `0` leaked `gen-*` dirs, `0` leaked budget bytes, and prior
/// follower rows 100% preserved.
#[test]
fn streaming_snapshot_hostile_v1_untagged_out_of_order_truncated_and_raw_empty_rejected() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let leader = cluster.elect_leader(Duration::from_secs(15));
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower id");

    cluster.write_on_leader(leader, |c| {
        c.execute_batch(
            "CREATE TABLE vault(id INTEGER PRIMARY KEY, secret TEXT NOT NULL); \
             INSERT INTO vault VALUES (1, 'intact-before-hostile');",
        )?;
        Ok(())
    });
    let seed_idx = cluster.applied_index(leader);
    assert!(
        cluster.pump_until(Duration::from_secs(10), |c| c.applied_index(follower)
            >= seed_idx)
    );

    let follower_vdir = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .versioned_dir();
    let gen_before = read_current_gen(&follower_vdir);
    let term = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .status()
        .expect("follower status")
        .term;
    let until = Instant::now() + Duration::from_secs(10);
    let follower_handle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();

    // 1. Legacy .v1 magic frame -> rejected fail-closed.
    let mut v1_bytes = b"amphora.snapshot.v1\0".to_vec();
    v1_bytes.extend_from_slice(&[0xAA; 64]);
    assert!(
        matches!(
            follower_handle.receive(leader, v1_bytes, until),
            Err(Refusal::Invalid { .. })
        ),
        "legacy .v1 payload must fail closed with Refusal::Invalid"
    );

    // 2. Untagged garbage bytes -> rejected fail-closed.
    assert!(
        matches!(
            follower_handle.receive(leader, vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x42], until),
            Err(Refusal::Invalid { .. })
        ),
        "untagged garbage bytes must fail closed with Refusal::Invalid"
    );

    // 3. Spoofed raw empty hyper-raft MsgSnapshot (bypassing snap_wire) -> rejected fail-closed.
    let spoofed_msg = hyper_raft::proto::Message {
        msg_type: hyper_raft::proto::MessageType::MsgSnapshot,
        from: leader,
        to: follower,
        term,
        snapshot: Some(Box::new(hyper_raft::proto::Snapshot {
            data: Vec::new(),
            metadata: Some(hyper_raft::proto::SnapshotMetadata {
                index: seed_idx + 100,
                term,
                conf_state: Some(hyper_raft::proto::ConfState {
                    voters: vec![1, 2, 3],
                    ..hyper_raft::proto::ConfState::default()
                }),
            }),
        })),
        ..hyper_raft::proto::Message::default()
    };
    let mut encoded_spoof = Vec::new();
    spoofed_msg.encode(&mut encoded_spoof);
    assert!(
        matches!(
            follower_handle.receive(leader, encoded_spoof, until),
            Err(Refusal::Invalid { .. })
        ),
        "spoofed raw empty MsgSnapshot must fail closed with Refusal::Invalid"
    );

    // 4. Out-of-order Data chunk (seq = 5 without Start, and after a real Start).
    let orphan_ooo = build_data_frame(leader, follower, term, 999, 5, false, b"orphan-chunk");
    // Orphan chunk without an active stream is ignored/aborted without installing anything.
    let _ = follower_handle.receive(leader, orphan_ooo, until);

    // Capture a REAL Start frame by partitioning follower, writing & compacting leader, then
    // intercepting Start so we can drive: (4b) out-of-order seq=5 and (5) truncated final chunk!
    cluster.partition(follower);
    cluster.write_on_leader(leader, |c| {
        for id in 2..=8i64 {
            c.execute(
                "INSERT INTO vault VALUES (?1, ?2)",
                amphora::sql::params![id, format!("extra-{id}")],
            )?;
        }
        Ok(())
    });
    assert!(
        cluster
            .nodes
            .get(&leader)
            .expect("leader")
            .handle()
            .compact_log(0, Instant::now() + Duration::from_secs(15))
            .expect("leader compact")
    );
    cluster.heal(follower);
    let mut captured_start: Option<Vec<u8>> = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && captured_start.is_none() {
        cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_START) {
                captured_start = Some(bytes);
                return None;
            }
            if from == leader && to == follower && snap_wire_kind(&bytes).is_some() {
                return None;
            }
            Some(bytes)
        });
        std::thread::sleep(Duration::from_millis(1));
    }
    let real_start = captured_start.expect("must capture a real Start frame from leader");
    let (s_from, s_to, s_term, s_stream_id) =
        snap_wire_header(&real_start).expect("decode real Start header");
    cluster.partition(follower);

    // (4b) Feed real Start, then send out-of-order Data(seq = 5) -> rejected!
    let rejected_before = follower_handle.snapshot_stats().inbound_rejected;
    follower_handle
        .receive(
            s_from,
            real_start.clone(),
            Instant::now() + Duration::from_secs(10),
        )
        .expect("valid Start accepted");
    let ooo_chunk = build_data_frame(s_from, s_to, s_term, s_stream_id, 5, false, b"out-of-order");
    let ooo_res =
        follower_handle.receive(s_from, ooo_chunk, Instant::now() + Duration::from_secs(10));
    assert!(
        matches!(ooo_res, Err(Refusal::Invalid { .. })),
        "out-of-order Data chunk (seq=5 when expected 0) must fail closed, got {ooo_res:?}"
    );
    assert!(follower_handle.snapshot_stats().inbound_rejected > rejected_before);

    // (5) Feed real Start again, then send valid-framed TRUNCATED final Data(seq = 0, is_final = true)
    // containing only a partial AMPHSNAP header -> SnapshotReader fails closed BEFORE CURRENT swap!
    let rejected_before_trunc = follower_handle.snapshot_stats().inbound_rejected;
    follower_handle
        .receive(s_from, real_start, Instant::now() + Duration::from_secs(10))
        .expect("re-start accepted");
    let truncated_chunk = build_data_frame(
        s_from,
        s_to,
        s_term,
        s_stream_id,
        0,
        true,
        b"AMPHSNAP\x00\x01truncated",
    );
    follower_handle
        .receive(
            s_from,
            truncated_chunk,
            Instant::now() + Duration::from_secs(10),
        )
        .expect("framing of truncated chunk is valid; worker must fail SnapshotReader");
    let trunc_rejected = cluster.pump_until(Duration::from_secs(10), |c| {
        c.nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .snapshot_stats()
            .inbound_rejected
            > rejected_before_trunc
    });
    assert!(
        trunc_rejected,
        "truncated snapshot stream must fail closed in SnapshotReader before CURRENT swap"
    );

    // Verify 0 leaked gens, 0 leaked budget bytes, CURRENT untouched, and baseline row intact!
    assert_eq!(read_current_gen(&follower_vdir), gen_before);
    let expected_before_gens = expected_gens(&gen_before);
    assert_eq!(
        wait_for_zero_leaked_gens(
            &follower_vdir,
            expected_before_gens.len(),
            Duration::from_secs(5),
        ),
        expected_before_gens
    );
    assert_eq!(wait_for_zero_images_held(Duration::from_secs(5)), 0);
    cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .db()
        .query_local(Instant::now() + Duration::from_secs(10), |c| {
            let secret: String = c.query_row("SELECT secret FROM vault WHERE id = 1", [], |r| {
                r.get(0usize)
            })?;
            assert_eq!(secret, "intact-before-hostile");
            Ok(())
        })
        .expect("read preserved secret row");
}
