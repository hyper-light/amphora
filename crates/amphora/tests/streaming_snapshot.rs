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
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

use amphora::database::{AnswerMax, Database};
use amphora::memory::{Charge, Use};
use amphora::replication::{Machine, ReplicaHandle};
use amphora_api::Refusal;
use amphora_api::replication::ReplicaConfig;
use hyper_durable::StateMachine as _;
use hyper_raft::wire::Record as _;
use sha2::{Digest, Sha256};

const SNAP_WIRE_MAGIC: &[u8] = b"amphora.snap.chunk.v2\0";
const SNAP_WIRE_VERSION: u8 = 1;
const SNAP_KIND_START: u8 = 1;
const SNAP_KIND_DATA: u8 = 2;
const SNAP_KIND_ACK: u8 = 3;
const SNAP_KIND_ABORT: u8 = 4;
const PAGE_BYTES: u64 = 4096;

/// Event-driven wake signal wired into every cluster replica's `ReplicaHandle::listen`, replacing
/// wall-clock sleeps with condvar waits woken directly by outgoing queue activity.
#[derive(Default)]
struct WakeSignal {
    notified: Mutex<bool>,
    cv: Condvar,
}

impl WakeSignal {
    fn notify(&self) {
        let mut notified = match self.notified.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        *notified = true;
        self.cv.notify_all();
    }

    fn wait_timeout(&self, timeout: Duration) {
        let mut notified = match self.notified.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if *notified {
            *notified = false;
            return;
        }
        let (mut guard, _) = match self.cv.wait_timeout(notified, timeout) {
            Ok(res) => res,
            Err(p) => p.into_inner(),
        };
        *guard = false;
    }
}

impl Wake for WakeSignal {
    fn wake(self: Arc<Self>) {
        self.notify();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notify();
    }
}

/// Serializes tests that inspect or tighten the process-wide `amphora::memory::process()` budget.
static PROCESS_BUDGET_LOCK: Mutex<()> = Mutex::new(());

/// Compile-time proof that the caller holds `PROCESS_BUDGET_LOCK`.
struct BudgetLock {
    _guard: MutexGuard<'static, ()>,
}

fn lock_budget() -> BudgetLock {
    BudgetLock {
        _guard: match PROCESS_BUDGET_LOCK.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        },
    }
}

/// RAII guard holding process budget charges so `Use::Images` / `Use::Queues` headroom shrinks to
/// a deterministic tight ceiling, automatically releasing all held bytes on drop (even on panic).
/// Requires a `&BudgetLock` witness so parallel tests can never race on `memory::process()`.
struct BudgetSqueezeGuard {
    _charges: Vec<Charge>,
}

impl BudgetSqueezeGuard {
    fn squeeze_images_room_to(_lock: &BudgetLock, target_room: u64) -> (Self, u64) {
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

    fn squeeze_images_room_below(_lock: &BudgetLock, ceiling: u64) -> (Self, u64) {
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

    fn squeeze_queues_room_to(_lock: &BudgetLock, target_room: u64) -> (Self, u64) {
        let budget = amphora::memory::process();
        let mut charges = Vec::new();
        for _ in 0..32 {
            let cur = budget.room(Use::Queues).expect("queues room");
            if cur <= target_room + 512 {
                break;
            }
            let take = cur.saturating_sub(target_room);
            match budget.take(Use::Sessions, take) {
                Ok(c) => charges.push(c),
                Err(_) => break,
            }
        }
        let observed = budget.room(Use::Queues).expect("queues room");
        (Self { _charges: charges }, observed)
    }

    /// Charges `Use::Queues` until `room(Use::Images)` drops to `0` while `room(Use::Queues)`
    /// stays large (because `room(Use::Queues)` excludes `Use::Queues`'s own charges).
    fn squeeze_images_room_to_zero_via_queues(_lock: &BudgetLock) -> (Self, u64, u64) {
        let budget = amphora::memory::process();
        let mut charges = Vec::new();
        for _ in 0..32 {
            let img_room = budget.room(Use::Images).expect("read image room");
            if img_room == 0 {
                break;
            }
            match budget.take(Use::Queues, img_room) {
                Ok(c) => charges.push(c),
                Err(_) => {
                    if let Ok(c) = budget.take(Use::Queues, (img_room / 2).max(1)) {
                        charges.push(c);
                    } else {
                        break;
                    }
                }
            }
        }
        let queues_room = budget.room(Use::Queues).expect("read queues room");
        let images_room = budget.room(Use::Images).expect("read image room");
        (Self { _charges: charges }, queues_room, images_room)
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
    fn open(dir: &Path, id: u64, voters: &[u64], signal: &Arc<WakeSignal>) -> Self {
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
        handle
            .listen(Waker::from(Arc::clone(signal)))
            .expect("attach listener waker");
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

    fn reopen(&mut self, voters: &[u64], signal: &Arc<WakeSignal>) {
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
        handle
            .listen(Waker::from(Arc::clone(signal)))
            .expect("attach listener waker");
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
    signal: Arc<WakeSignal>,
}

impl Cluster {
    fn open_three(dir: &Path) -> Self {
        let voters = [1u64, 2, 3];
        let signal = Arc::new(WakeSignal::default());
        let mut nodes = BTreeMap::new();
        for id in voters {
            nodes.insert(id, Node::open(dir, id, &voters, &signal));
        }
        Self {
            nodes,
            partitioned: BTreeSet::new(),
            peak_images_held: 0,
            signal,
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
                let left = deadline.saturating_duration_since(Instant::now());
                self.signal.wait_timeout(left.min(Duration::from_millis(5)));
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
        let signal = Arc::clone(&self.signal);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let until = Instant::now() + Duration::from_secs(30);
            let res = db.call(until, AnswerMax::fixed(), f);
            let _ = tx.send(res);
            signal.notify();
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        let outcome = loop {
            let moved = self.relay_once();
            match rx.try_recv() {
                Ok(res) => break res,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    assert!(
                        Instant::now() < deadline,
                        "write_on_leader timed out waiting for commit"
                    );
                    if moved == 0 {
                        let left = deadline.saturating_duration_since(Instant::now());
                        self.signal.wait_timeout(left.min(Duration::from_millis(5)));
                    }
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
    signal: &WakeSignal,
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
        let left = deadline.saturating_duration_since(Instant::now());
        signal.wait_timeout(left.min(Duration::from_millis(5)));
    }
}

fn wait_for_zero_images_held(signal: &WakeSignal, timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    loop {
        let held = amphora::memory::process().held(Use::Images);
        if held == 0 || Instant::now() >= deadline {
            return held;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        signal.wait_timeout(left.min(Duration::from_millis(5)));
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
    let payload_len = u32::try_from(payload.len()).expect("payload fits in u32");
    out.extend_from_slice(&payload_len.to_le_bytes());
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
    let budget_lock = lock_budget();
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
    let batch_step = usize::try_from(BATCH_ROWS).expect("batch rows fits in usize");
    for batch_start in (1..=TOTAL_ROWS).step_by(batch_step) {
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
        BudgetSqueezeGuard::squeeze_images_room_to(&budget_lock, target_budget_room);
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
    let leaked_ram = wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5));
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
    let gens =
        wait_for_zero_leaked_gens(&cluster.signal, &follower_vdir, 1, Duration::from_secs(5));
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
    let signal = Arc::clone(&cluster.signal);
    cluster
        .nodes
        .get_mut(&follower)
        .expect("follower")
        .reopen(&[1, 2, 3], &signal);
    check_follower_parity(cluster.nodes.get(&follower).expect("follower").db());
}

/// Done When #2 (`AC-MB.1.2`):
/// Deterministic refusal when chunk RAM budget or staging disk room is exhausted, with `0` leaked
/// budget bytes, `0` leaked `gen-*` staging directories, and clean recovery once room is restored.
#[test]
fn streaming_snapshot_chunk_ram_and_staging_disk_exhaustion_refuse_deterministically() {
    let budget_lock = lock_budget();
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
        let (_ram_guard, squeezed) =
            BudgetSqueezeGuard::squeeze_images_room_below(&budget_lock, 6144);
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
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );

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
            &cluster.signal,
            &follower_vdir,
            expected_before_gens.len(),
            Duration::from_secs(5),
        ),
        expected_before_gens
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );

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
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
    assert_eq!(
        wait_for_zero_leaked_gens(&cluster.signal, &follower_vdir, 1, Duration::from_secs(5)).len(),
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
    // Commit one sentinel write on the connected quorum so leader's async compaction WAL
    // Write { start } settles before healing the partitioned follower.
    cluster.write_on_leader(leader, |c| {
        c.execute("UPDATE state SET label = 'post-compact' WHERE id = 2", [])?;
        Ok(())
    });

    let assert_baseline_preserved = |cluster: &Cluster| {
        assert_eq!(
            read_current_gen(&follower_vdir),
            baseline_gen,
            "CURRENT must stay untouched after aborted snapshot"
        );
        let expected_baseline_gens = expected_gens(&baseline_gen);
        let gens = wait_for_zero_leaked_gens(
            &cluster.signal,
            &follower_vdir,
            expected_baseline_gens.len(),
            Duration::from_secs(5),
        );
        assert_eq!(
            gens, expected_baseline_gens,
            "zero leaked staging gen-* dirs"
        );
        assert_eq!(
            wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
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
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                let in_chunks = follower_handle.snapshot_stats().inbound_chunks;
                if in_chunks >= 2 {
                    disconnected = true;
                    return None;
                }
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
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
        let moved = cluster.relay_once_with(|from, to, mut bytes| {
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
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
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
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                data_seen += 1;
                if data_seen >= 2 {
                    paused_for_transfer = true;
                    return None;
                }
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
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
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
    assert_eq!(
        wait_for_zero_leaked_gens(&cluster.signal, &follower_vdir, 1, Duration::from_secs(5)).len(),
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
    // Commit one sentinel write on the connected quorum so leader's async compaction WAL
    // Write { start } settles on disk before healing follower (prevents MsgAppend race).
    cluster.write_on_leader(leader, |c| {
        c.execute("INSERT INTO vault VALUES (99, 'post-compact')", [])?;
        Ok(())
    });
    cluster.heal(follower);
    let mut captured_start: Option<Vec<u8>> = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && captured_start.is_none() {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_START) {
                captured_start = Some(bytes);
                return None;
            }
            if from == leader && to == follower && snap_wire_kind(&bytes).is_some() {
                return None;
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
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
            &cluster.signal,
            &follower_vdir,
            expected_before_gens.len(),
            Duration::from_secs(5),
        ),
        expected_before_gens
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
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

fn snap_data_info(bytes: &[u8]) -> Option<(u64, bool, usize)> {
    if snap_wire_kind(bytes) != Some(SNAP_KIND_DATA) || bytes.len() < 109 {
        return None;
    }
    let seq = u64::from_le_bytes(bytes[56..64].try_into().ok()?);
    let is_final = bytes[64] != 0;
    let payload_len = usize::try_from(u32::from_le_bytes(bytes[65..69].try_into().ok()?)).ok()?;
    Some((seq, is_final, payload_len))
}

fn snap_ack_info(bytes: &[u8]) -> Option<(u64, u32, bool)> {
    if snap_wire_kind(bytes) != Some(SNAP_KIND_ACK) || bytes.len() < 77 {
        return None;
    }
    let acked_seq = u64::from_le_bytes(bytes[56..64].try_into().ok()?);
    let max_chunk_bytes = u32::from_le_bytes(bytes[64..68].try_into().ok()?);
    let completed = bytes[68] != 0;
    Some((acked_seq, max_chunk_bytes, completed))
}

fn recompute_frame_checksum(frame: &mut [u8]) {
    let body_end = frame.len() - 8;
    let digest = Sha256::digest(&frame[..body_end]);
    frame[body_end..].copy_from_slice(&digest[..8]);
}

fn build_ack_frame(
    from: u64,
    to: u64,
    term: u64,
    stream_id: u64,
    acked_seq: u64,
    max_chunk_bytes: u32,
    completed: bool,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(SNAP_WIRE_MAGIC);
    out.push(SNAP_WIRE_VERSION);
    out.push(SNAP_KIND_ACK);
    out.extend_from_slice(&from.to_le_bytes());
    out.extend_from_slice(&to.to_le_bytes());
    out.extend_from_slice(&term.to_le_bytes());
    out.extend_from_slice(&stream_id.to_le_bytes());
    out.extend_from_slice(&acked_seq.to_le_bytes());
    out.extend_from_slice(&max_chunk_bytes.to_le_bytes());
    out.push(u8::from(completed));
    let checksum = Sha256::digest(&out);
    out.extend_from_slice(&checksum[..8]);
    out
}

fn build_data_frame_running(
    routing: (u64, u64, u64, u64),
    seq: u64,
    is_final: bool,
    hasher: &mut Sha256,
    payload: &[u8],
) -> Vec<u8> {
    let (from, to, term, stream_id) = routing;
    hasher.update(payload);
    let digest: [u8; 32] = hasher.clone().finalize().into();
    let payload_len = u32::try_from(payload.len()).expect("payload fits in u32");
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
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&digest);
    out.extend_from_slice(payload);
    let checksum = Sha256::digest(&out);
    out.extend_from_slice(&checksum[..8]);
    out
}

fn setup_lagging_follower(
    cluster: &mut Cluster,
    blob_rows: i64,
    blob_size: usize,
) -> (u64, u64, u64) {
    let leader = cluster.elect_leader(Duration::from_secs(15));
    let peers: Vec<u64> = [1u64, 2, 3]
        .into_iter()
        .filter(|&id| id != leader)
        .collect();
    let healthy = peers[0];
    let follower = peers[1];

    cluster.write_on_leader(leader, |c| {
        c.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, body BLOB NOT NULL); \
             INSERT INTO t VALUES (0, randomblob(4096));",
        )?;
        Ok(())
    });
    let seed_idx = cluster.applied_index(leader);
    assert!(cluster.pump_until(Duration::from_secs(10), |c| {
        c.applied_index(healthy) >= seed_idx && c.applied_index(follower) >= seed_idx
    }));

    cluster.partition(follower);
    cluster.write_on_leader(leader, move |c| {
        for id in 1..=blob_rows {
            c.execute(
                &format!("INSERT INTO t VALUES (?1, randomblob({blob_size}))"),
                [id],
            )?;
        }
        Ok(())
    });
    let _ = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .compact_log(0, Instant::now() + Duration::from_secs(15))
        .expect("compact_log");
    cluster.write_on_leader(leader, |c| {
        c.execute("INSERT INTO t VALUES (999999, zeroblob(64))", [])?;
        Ok(())
    });
    (leader, healthy, follower)
}

fn capture_start_frame(cluster: &mut Cluster, leader: u64, follower: u64) -> Vec<u8> {
    cluster.heal(follower);
    let mut captured = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && captured.is_none() {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_START) {
                captured = Some(bytes);
                return None;
            }
            if from == leader && to == follower && snap_wire_kind(&bytes).is_some() {
                return None;
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    captured.expect("must capture Frame::Start from leader")
}

/// Regression (V1 #1): A non-empty raw wire `MsgSnapshot` arriving while a follower has an active
/// streaming snapshot (whose worker holds `VersionedStorage::install_lock`) MUST be rejected with
/// `Refusal::Invalid` without entering `Machine::install` or deadlocking the Raft actor thread.
#[test]
fn streaming_snapshot_rejects_nonempty_msg_snapshot_during_active_stream_without_deadlock() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 10, 32768);

    // Build a valid non-empty `amphora.snapshot.v2\0` image.
    let snap_dir = tempfile::tempdir().expect("snap_dir");
    let conf = hyper_raft::proto::ConfState {
        voters: vec![1, 2, 3],
        ..hyper_raft::proto::ConfState::default()
    };
    let mut src_machine =
        Machine::open(&snap_dir.path().join("src.db"), conf.clone()).expect("open src machine");
    let mut raw_image = Vec::new();
    let _ = src_machine.image(&mut raw_image).expect("build v2 image");
    assert!(!raw_image.is_empty());

    let leader_status = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .status()
        .expect("leader status");

    // Deliver Start + StartAck + Chunk 0 (non-final), dropping Chunk 1+ so `amphora-snap-rx`
    // holds `install_lock` waiting for Chunk 1.
    cluster.heal(follower);
    let mut delivered_chunk0 = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !delivered_chunk0 {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader
                && to == follower
                && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA)
                && let Some((seq, is_final, _)) = snap_data_info(&bytes)
            {
                if seq == 0 && !is_final {
                    delivered_chunk0 = true;
                    return Some(bytes);
                }
                return None;
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    assert!(delivered_chunk0, "must deliver Chunk 0");

    // Wait for follower's worker to consume Chunk 0 and emit Ack(0) (proving SnapshotReader::open
    // has run and acquired `install_lock`).
    let mut saw_chunk0_ack = false;
    let ack_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < ack_deadline && !saw_chunk0_ack {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == follower
                && to == leader
                && snap_wire_kind(&bytes) == Some(SNAP_KIND_ACK)
                && let Some((0, _, false)) = snap_ack_info(&bytes)
            {
                saw_chunk0_ack = true;
                return None;
            }
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA) {
                return None;
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = ack_deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    assert!(saw_chunk0_ack, "follower worker must consume Chunk 0");

    let msg = hyper_raft::proto::Message {
        msg_type: hyper_raft::proto::MessageType::MsgSnapshot,
        from: leader,
        to: follower,
        term: leader_status.term,
        snapshot: Some(Box::new(hyper_raft::proto::Snapshot {
            data: raw_image,
            metadata: Some(hyper_raft::proto::SnapshotMetadata {
                conf_state: Some(conf),
                index: leader_status.applied.saturating_add(10),
                term: leader_status.term,
            }),
        })),
        ..hyper_raft::proto::Message::default()
    };
    let mut encoded = Vec::new();
    msg.encode(&mut encoded);

    let follower_handle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    let recv_res =
        follower_handle.receive(leader, encoded, Instant::now() + Duration::from_secs(3));
    assert!(
        matches!(recv_res, Err(Refusal::Invalid { .. })),
        "non-empty raw wire MsgSnapshot must be rejected with Refusal::Invalid, got {recv_res:?}"
    );
    let probe =
        follower_handle.set_snapshot_disk_budget(64 << 20, Instant::now() + Duration::from_secs(3));
    assert!(
        probe.is_ok(),
        "follower Raft actor thread must remain live after non-empty MsgSnapshot: {probe:?}"
    );
}

/// Regression (V1 #2 + V2 #1): Leader gates chunk production on `StartAck.max_chunk_bytes` and
/// slices residual chunks on mid-stream shrink so asymmetric followers never livelock.
#[test]
fn streaming_snapshot_respects_negotiated_smaller_start_ack_and_midstream_shrink() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 10, 32768);
    let target_idx = cluster.applied_index(leader);

    cluster.heal(follower);
    let mut saw_start_ack = false;
    let mut current_limit: usize = 8192;
    let mut chunks_checked = 0usize;
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let moved = cluster.relay_once_with(|from, to, mut bytes| {
            if from == follower && to == leader && snap_wire_kind(&bytes) == Some(SNAP_KIND_ACK)
                && let Some((acked_seq, _, completed)) = snap_ack_info(&bytes)
                && !completed
            {
                if acked_seq == u64::MAX {
                    saw_start_ack = true;
                    current_limit = 8192;
                } else if acked_seq >= 1 {
                    // Shrink mid-stream to 4096 B to exercise dynamic ChunkPipeWriter + pending_chunk slicing.
                    current_limit = 4096;
                }
                let limit_u32 = u32::try_from(current_limit).expect("fits u32");
                bytes[64..68].copy_from_slice(&limit_u32.to_le_bytes());
                recompute_frame_checksum(&mut bytes);
                return Some(bytes);
            }
            if from == leader && to == follower && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA)
                && let Some((seq, _is_final, payload_len)) = snap_data_info(&bytes)
            {
                assert!(
                    payload_len <= current_limit,
                    "Data(seq={seq}) payload_len={payload_len} exceeded negotiated limit {current_limit}"
                );
                chunks_checked += 1;
            }
            Some(bytes)
        });
        if cluster.applied_index(follower) >= target_idx
            && cluster
                .nodes
                .get(&leader)
                .expect("leader")
                .handle()
                .snapshot_stats()
                .outbound_completed
                >= 1
        {
            break;
        }
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    assert!(saw_start_ack, "must negotiate StartAck");
    assert!(
        chunks_checked > 4,
        "must verify multiple negotiated chunks, got {chunks_checked}"
    );
    assert!(
        cluster.applied_index(follower) >= target_idx,
        "follower must complete install under smaller & shrinking negotiated chunk sizes"
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
}

/// Regression (V2 #2 + V2 #6): Leader rejects premature `Ack { completed: true }` with
/// `Refusal::Invalid`, and follower rejects non-leader `Frame::Start` (at `cur_term` or forged
/// `u64::MAX`) without cancelling the active leader's streaming snapshot.
#[test]
fn streaming_snapshot_rejects_forged_completed_ack_and_non_leader_hijack() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, healthy_peer, follower) = setup_lagging_follower(&mut cluster, 10, 32768);

    // Part A: Forged `Ack { completed: true }` during `StartAck` -> Refusal::Invalid, 0 completed.
    let start = capture_start_frame(&mut cluster, leader, follower);
    let (s_from, s_to, s_term, s_sid) = snap_wire_header(&start).expect("header");
    assert_eq!(s_from, leader);
    assert_eq!(s_to, follower);
    let leader_handle = cluster.nodes.get(&leader).expect("leader").handle().clone();
    let before_leader = leader_handle.snapshot_stats();
    let forged_ack = build_ack_frame(follower, leader, s_term, s_sid, 9999, 0, true);
    let ack_res = leader_handle.receive(
        follower,
        forged_ack,
        Instant::now() + Duration::from_secs(5),
    );
    assert!(
        matches!(ack_res, Err(Refusal::Invalid { .. })),
        "premature completed Ack must return Refusal::Invalid, got {ack_res:?}"
    );
    assert_eq!(
        leader_handle.snapshot_stats().outbound_completed,
        before_leader.outbound_completed
    );

    // Part B: Non-leader `Frame::Start` at `cur_term` and forged `term = u64::MAX` must NOT
    // cancel the active leader's snapshot on follower.
    let follower_handle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    follower_handle
        .receive(
            leader,
            start.clone(),
            Instant::now() + Duration::from_secs(5),
        )
        .expect("leader Start accepted");
    let before_follower = follower_handle.snapshot_stats();

    let mut hijack_same_term = start.clone();
    hijack_same_term[24..32].copy_from_slice(&healthy_peer.to_le_bytes());
    hijack_same_term[48..56].copy_from_slice(&77_777u64.to_le_bytes());
    recompute_frame_checksum(&mut hijack_same_term);
    let _ = follower_handle.receive(
        healthy_peer,
        hijack_same_term,
        Instant::now() + Duration::from_secs(5),
    );

    let mut hijack_max_term = start;
    hijack_max_term[24..32].copy_from_slice(&healthy_peer.to_le_bytes());
    hijack_max_term[40..48].copy_from_slice(&u64::MAX.to_le_bytes());
    hijack_max_term[48..56].copy_from_slice(&77_778u64.to_le_bytes());
    recompute_frame_checksum(&mut hijack_max_term);
    let _ = follower_handle.receive(
        healthy_peer,
        hijack_max_term,
        Instant::now() + Duration::from_secs(5),
    );

    let after_follower = follower_handle.snapshot_stats();
    assert_eq!(
        after_follower.inbound_cancelled, before_follower.inbound_cancelled,
        "non-leader Start must never cancel active leader snapshot"
    );
    assert_eq!(
        after_follower.inbound_started, before_follower.inbound_started,
        "non-leader Start must never start a hijacked inbound install"
    );
}

/// Regression (V1 #4 + V2 #3): Follower enforces strict stop-and-wait (`AwaitingChunk`) on
/// pipelined `Data` chunks (never holding > 1 chunk RAM or dropping intermediate Acks) AND
/// rejects stray `Data(final_seq + 1)` during `Finalizing` without cancelling the finalizing install.
#[test]
fn streaming_snapshot_enforces_stop_and_wait_and_preserves_finalizing_on_stray_data() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 8, 16384);
    let target_idx = cluster.applied_index(leader);

    // Part A: Stray `Data(final_seq + 1)` injected right after `is_final = true` enters
    // `Finalizing` must return `Refusal::Invalid` WITHOUT cancelling the finalizing snapshot!
    cluster.heal(follower);
    let mut hasher = Sha256::new();
    let mut injected_stray = false;
    let mut captured_start: Option<Vec<u8>> = None;
    let mut captured_payloads: Vec<Vec<u8>> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && !injected_stray {
        let mut extra_frame: Option<Vec<u8>> = None;
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower {
                match snap_wire_kind(&bytes) {
                    Some(SNAP_KIND_START) if captured_start.is_none() => {
                        captured_start = Some(bytes.clone());
                    }
                    Some(SNAP_KIND_DATA) => {
                        if let Some((seq, is_final, plen)) = snap_data_info(&bytes) {
                            let payload = &bytes[101..101 + plen];
                            if usize::try_from(seq).ok() == Some(captured_payloads.len())
                                && captured_payloads.len() < 3
                            {
                                captured_payloads.push(payload.to_vec());
                            }
                            hasher.update(payload);
                            if is_final {
                                let routing = snap_wire_header(&bytes).expect("hdr");
                                let mut next_h = hasher.clone();
                                extra_frame = Some(build_data_frame_running(
                                    routing,
                                    seq + 1,
                                    false,
                                    &mut next_h,
                                    b"stray",
                                ));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Some(bytes)
        });
        if let Some(frame) = extra_frame {
            let res = cluster
                .nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .receive(leader, frame, Instant::now() + Duration::from_secs(5));
            assert!(
                matches!(res, Err(Refusal::Invalid { .. })),
                "stray Data during Finalizing must return Refusal::Invalid, got {res:?}"
            );
            injected_stray = true;
        }
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    assert!(injected_stray, "must inject stray Data during Finalizing");
    assert_eq!(
        cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .snapshot_stats()
            .inbound_cancelled,
        0,
        "stray Data during Finalizing must NOT cancel the valid finalizing snapshot"
    );
    assert!(
        cluster.pump_until(Duration::from_secs(15), |c| c.applied_index(follower)
            >= target_idx),
        "finalizing snapshot must complete cleanly after stray Data"
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );

    // Part B: Verify stop-and-wait on pipelined Data(0..3) on a fresh follower stream.
    let dir2 = tempfile::tempdir().expect("dir2");
    let mut cluster2 = Cluster::open_three(dir2.path());
    let (leader2, _healthy2, follower2) = setup_lagging_follower(&mut cluster2, 10, 32768);
    let mut start2 = capture_start_frame(&mut cluster2, leader2, follower2);
    cluster2.partition(follower2);
    let (s_from, s_to, s_term, s_sid) = snap_wire_header(&start2).expect("hdr");
    let fresh_sid = s_sid.wrapping_add(100);
    start2[48..56].copy_from_slice(&fresh_sid.to_le_bytes());
    recompute_frame_checksum(&mut start2);

    assert!(captured_payloads.len() >= 3);
    let fhandle2 = cluster2
        .nodes
        .get(&follower2)
        .expect("follower2")
        .handle()
        .clone();
    fhandle2
        .receive(s_from, start2, Instant::now() + Duration::from_secs(5))
        .expect("fresh Start accepted");
    let _ = fhandle2.drain_all();

    let mut run_h = Sha256::new();
    let frames: Vec<Vec<u8>> = captured_payloads
        .iter()
        .take(3)
        .enumerate()
        .map(|(i, p)| {
            build_data_frame_running(
                (s_from, s_to, s_term, fresh_sid),
                u64::try_from(i).expect("fits u64"),
                false,
                &mut run_h,
                p,
            )
        })
        .collect();
    let single_chunk = u64::try_from(captured_payloads[0].len()).expect("fits u64");
    let mut peak_held = 0u64;
    let mut results = Vec::new();
    for frame in frames {
        let res = fhandle2.receive(s_from, frame, Instant::now() + Duration::from_secs(5));
        peak_held = peak_held.max(amphora::memory::process().held(Use::Images));
        results.push(res);
    }
    assert!(
        peak_held <= single_chunk,
        "stop-and-wait must bound live held RAM to <= 1 chunk ({single_chunk} B), observed {peak_held} B"
    );
    let all_ok = results.iter().all(Result::is_ok);
    if all_ok {
        // If worker finished each chunk before the next arrived, every intermediate Ack must be emitted.
        let mut acked = Vec::new();
        let _ = cluster2.pump_until(Duration::from_secs(2), |_| {
            for msg in fhandle2.drain_all().unwrap_or_default() {
                if let Some((seq, _, _)) = snap_ack_info(&msg.bytes) {
                    acked.push(seq);
                }
            }
            acked.contains(&0) && acked.contains(&1)
        });
        assert!(acked.contains(&0) && acked.contains(&1));
    } else {
        assert!(
            results
                .iter()
                .any(|r| matches!(r, Err(Refusal::Invalid { .. }))),
            "pipelined chunks during ConsumingChunk must return Refusal::Invalid, got {results:?}"
        );
    }
}

/// Regression (V2 #4 + V2 #5): `wire_room` stays continuous and monotonic above `api::REQUEST_MAX`,
/// `Frame::Start` returns typed `Err(Refusal::TooLarge)` when `stream_room < MIN_CHUNK_RAM_BYTES`,
/// and `Frame::Start` opens `mem_stream` before checking `chunk_payload_budget` (never emitting
/// `StartAck { max_chunk_bytes: 0 }`).
#[test]
fn streaming_snapshot_admission_wire_room_monotonic_and_stream_room_typed_refusal() {
    let budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");

    // Part A: `wire_room` monotonicity across `api::REQUEST_MAX` (30 MiB vs 32 MiB + 2 KiB).
    let request_max = u64::try_from(amphora_api::REQUEST_MAX).expect("REQUEST_MAX fits u64");
    let signal = Arc::new(WakeSignal::default());
    let solo = Node::open(dir.path(), 1, &[1, 2, 3], &signal);
    let wire_below = {
        let (_g, _) = BudgetSqueezeGuard::squeeze_queues_room_to(&budget_lock, 30 << 20);
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && solo.handle().wire_bytes() > (16 << 20) {
            let left = deadline.saturating_duration_since(Instant::now());
            signal.wait_timeout(left.min(Duration::from_millis(10)));
        }
        solo.handle().wire_bytes()
    };
    let wire_above = {
        let (_g, obs) =
            BudgetSqueezeGuard::squeeze_queues_room_to(&budget_lock, request_max + 2048);
        assert!(obs > request_max);
        // Wait for the actor's rebound tick to update `wire_bytes()` from `wire_below`.
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && solo.handle().wire_bytes() == wire_below {
            let left = deadline.saturating_duration_since(Instant::now());
            signal.wait_timeout(left.min(Duration::from_millis(10)));
        }
        solo.handle().wire_bytes()
    };
    drop(solo);
    assert!(
        wire_above >= 4205 && wire_above > wire_below,
        "wire_bytes must stay strictly monotonic above REQUEST_MAX: 30 MiB -> {wire_below}, 32 MiB+2 KiB -> {wire_above}"
    );

    // Part B + C: stream_room exhaustion returns Err(Refusal::TooLarge), and Start accounts for
    // its own stream so it never emits StartAck { max_chunk_bytes: 0 }.
    let dir2 = tempfile::tempdir().expect("dir2");
    let mut cluster = Cluster::open_three(dir2.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 6, 16384);
    let start = capture_start_frame(&mut cluster, leader, follower);
    cluster.partition(follower);

    let budget = amphora::memory::process();
    // Case B: image_room >= 8301, stream_room < 8301 -> typed TooLarge!
    {
        let _s1 = budget.stream(Use::Images);
        let _s2 = budget.stream(Use::Images);
        let (_squeeze, room) = BudgetSqueezeGuard::squeeze_images_room_to(&budget_lock, 12_288);
        let _ = room;
        let res = cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .receive(
                leader,
                start.clone(),
                Instant::now() + Duration::from_secs(5),
            );
        assert!(
            matches!(res, Err(Refusal::TooLarge { .. })),
            "stream_room exhaustion must return Err(Refusal::TooLarge), got {res:?}"
        );
        let mut saw_abort = false;
        for msg in cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .drain_all()
            .unwrap_or_default()
        {
            if msg.to == leader && snap_wire_kind(&msg.bytes) == Some(SNAP_KIND_ABORT) {
                saw_abort = true;
            }
        }
        assert!(saw_abort, "follower must send Abort(ResourceExhausted)");
    }

    // Case C: 16 KiB room + 1 existing stream -> follower opening its own stream makes 2 streams
    // (8 KiB/stream < 8301 B) -> must refuse Start with TooLarge, NEVER emit StartAck(0)!
    {
        let _existing = budget.stream(Use::Images);
        let (_squeeze, _) = BudgetSqueezeGuard::squeeze_images_room_to(&budget_lock, 16_384);
        let res = cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .receive(leader, start, Instant::now() + Duration::from_secs(5));
        assert!(
            matches!(res, Err(Refusal::TooLarge { .. })),
            "Start must count its own mem_stream and refuse TooLarge, got {res:?}"
        );
        for msg in cluster
            .nodes
            .get(&follower)
            .expect("follower")
            .handle()
            .drain_all()
            .unwrap_or_default()
        {
            if msg.to == leader
                && snap_wire_kind(&msg.bytes) == Some(SNAP_KIND_ACK)
                && let Some((_, max_chunk, _)) = snap_ack_info(&msg.bytes)
            {
                assert_ne!(
                    max_chunk, 0,
                    "must NEVER emit StartAck with max_chunk_bytes = 0"
                );
            }
        }
    }
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
}

/// Regression (V1 #3 + V2 P3 #3): Replaying a duplicate `Frame::Start` for an already-installed
/// `(index, term)` snapshot (where `log.match_term(index, term)` holds) is rejected up front
/// without arming an orphaned `armed_install`, and a subsequent higher-index snapshot installs
/// cleanly.
#[test]
fn streaming_snapshot_duplicate_start_already_installed_does_not_brick_follower() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 6, 16384);
    let target1 = cluster.applied_index(leader);

    // Capture the real Start frame while letting the full snapshot install cleanly.
    cluster.heal(follower);
    let mut saved_start: Option<Vec<u8>> = None;
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader
                && to == follower
                && snap_wire_kind(&bytes) == Some(SNAP_KIND_START)
                && saved_start.is_none()
            {
                saved_start = Some(bytes.clone());
            }
            Some(bytes)
        });
        if cluster.applied_index(follower) >= target1
            && cluster
                .nodes
                .get(&follower)
                .expect("follower")
                .handle()
                .snapshot_stats()
                .inbound_completed
                >= 1
        {
            break;
        }
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    let mut dup_start = saved_start.expect("saved Start frame");
    assert!(cluster.applied_index(follower) >= target1);

    // Replay the same (index, term) Start with a fresh stream_id -> must reject up front with
    // Abort(Rejected) without starting a duplicate install or arming an orphaned armed_install.
    let (_f, _t, _term, old_sid) = snap_wire_header(&dup_start).expect("hdr");
    let new_sid = old_sid.wrapping_add(500);
    dup_start[48..56].copy_from_slice(&new_sid.to_le_bytes());
    recompute_frame_checksum(&mut dup_start);
    let fhandle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    let started_before = fhandle.snapshot_stats().inbound_started;
    let _ = fhandle.receive(leader, dup_start, Instant::now() + Duration::from_secs(5));
    assert_eq!(
        fhandle.snapshot_stats().inbound_started,
        started_before,
        "duplicate Start for already-covered (index, term) must be rejected up front"
    );

    // Prove follower is NOT bricked: partition, grow leader, compact, heal -> second snapshot succeeds!
    cluster.partition(follower);
    cluster.write_on_leader(leader, |c| {
        for id in 100..=106i64 {
            c.execute("INSERT INTO t VALUES (?1, randomblob(16384))", [id])?;
        }
        Ok(())
    });
    let _ = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .compact_log(0, Instant::now() + Duration::from_secs(15))
        .expect("second compact_log");
    cluster.write_on_leader(leader, |c| {
        c.execute("INSERT INTO t VALUES (999998, zeroblob(64))", [])?;
        Ok(())
    });
    let target2 = cluster.applied_index(leader);
    cluster.heal(follower);
    assert!(
        cluster.pump_until(Duration::from_secs(20), |c| c.applied_index(follower)
            >= target2),
        "follower must install subsequent streaming snapshot cleanly"
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
}

/// Regression (R2 V2 #1, P1): When `Use::Images` room drops to `0` while `Use::Queues` retains
/// headroom, `wire_room` floors the `Use::Images` term at `CONTROL_RECORD_BYTES` (`186 B`) so
/// healthy Raft leaders continue heartbeating and never fence.
#[test]
fn streaming_snapshot_wire_room_zero_images_room_never_fences_leader() {
    let budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let leader = cluster.elect_leader(Duration::from_secs(15));
    // Wait for the initial term no-op to apply across the cluster so idle heartbeats run
    // without concurrent SQLite/Versioned startup allocations while process RAM is pinned at 0.
    assert!(
        cluster.pump_until(Duration::from_secs(10), |c| {
            [1u64, 2, 3].into_iter().all(|id| c.applied_index(id) >= 1)
        }),
        "initial term no-op must apply before squeezing Use::Images room to zero"
    );
    let lhandle = cluster.nodes.get(&leader).expect("leader").handle().clone();
    let before_wire = lhandle.wire_bytes();

    let (_guard, queues_room, images_room) =
        BudgetSqueezeGuard::squeeze_images_room_to_zero_via_queues(&budget_lock);
    assert!(
        queues_room >= 1024 && images_room == 0,
        "expected room(Use::Queues)={queues_room} large and room(Use::Images)={images_room} == 0"
    );

    // Pump across multiple rebound ticks and heartbeats; wait until `wire_bytes` drops to the
    // squeezed bound (or 400ms elapses), verifying heartbeats keep running unfenced.
    let mut min_wire = before_wire;
    let deadline = Instant::now() + Duration::from_millis(600);
    while Instant::now() < deadline {
        min_wire = min_wire.min(lhandle.wire_bytes());
        let status = lhandle.status();
        assert!(
            status.is_ok(),
            "leader must never fence when Use::Images room == 0 (min_wire={min_wire}, status={status:?})"
        );
        let _ = cluster.relay_once();
        let left = deadline.saturating_duration_since(Instant::now());
        cluster
            .signal
            .wait_timeout(left.min(Duration::from_millis(10)));
    }
    assert!(
        min_wire >= 186,
        "wire_bytes must stay at or above CONTROL_RECORD_BYTES (186 B), observed {min_wire} B"
    );
    assert!(
        lhandle.status().is_ok_and(|s| s.leader == leader),
        "leader must remain elected and unfenced"
    );
}

/// Regression (R2 V2 #2, P2): Stale or mismatched `Frame::Ack` (`acked_seq` does not match
/// `OutboundSnapPhase`) is ignored BEFORE evaluating `negotiated_max`, cancelling on
/// `ResourceExhausted`, or refreshing `last_activity`.
#[test]
fn streaming_snapshot_stale_or_mismatched_ack_ignored_without_mutating_or_cancelling() {
    let _budget_lock = lock_budget();

    // Part A: Negotiate StartAck, cap Ack(0) at 8192 B, then inject stale StartAck(65536) before
    // leader emits Data(1) -> Data(1) must stay <= 8192 B.
    let dir1 = tempfile::tempdir().expect("dir1");
    let mut cluster1 = Cluster::open_three(dir1.path());
    let (leader1, _healthy1, follower1) = setup_lagging_follower(&mut cluster1, 10, 32768);
    cluster1.heal(follower1);

    let mut injected_stale = false;
    let mut chunk1_len: Option<usize> = None;
    let mut routing: Option<(u64, u64, u64, u64)> = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && chunk1_len.is_none() {
        let mut stale_to_inject = None;
        let moved = cluster1.relay_once_with(|from, to, mut bytes| {
            if from == follower1
                && to == leader1
                && snap_wire_kind(&bytes) == Some(SNAP_KIND_ACK)
                && let Some((0, _, false)) = snap_ack_info(&bytes)
                && !injected_stale
            {
                let hdr = snap_wire_header(&bytes).expect("hdr");
                routing = Some(hdr);
                bytes[64..68].copy_from_slice(&8192u32.to_le_bytes());
                recompute_frame_checksum(&mut bytes);
                stale_to_inject = Some(build_ack_frame(
                    hdr.0,
                    hdr.1,
                    hdr.2,
                    hdr.3,
                    u64::MAX,
                    65536,
                    false,
                ));
                injected_stale = true;
                return Some(bytes);
            }
            if from == leader1
                && to == follower1
                && snap_wire_kind(&bytes) == Some(SNAP_KIND_DATA)
                && let Some((1, _, plen)) = snap_data_info(&bytes)
                && injected_stale
            {
                chunk1_len = Some(plen);
            }
            Some(bytes)
        });
        if let Some(stale) = stale_to_inject {
            let (f, _, _, _) = routing.expect("routing");
            let _ = cluster1
                .nodes
                .get(&leader1)
                .expect("leader1")
                .handle()
                .receive(f, stale, Instant::now() + Duration::from_secs(5));
        }
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster1
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    assert!(injected_stale, "must inject stale StartAck after Ack(0)");
    let len1 = chunk1_len.expect("leader must emit Data(1)");
    assert!(
        len1 <= 8192,
        "stale StartAck must not inflate negotiated_max back above 8192 B (got {len1} B)"
    );

    // Part B: Bogus Ack(acked_seq=999999, max_chunk_bytes=0) during StartAck must NOT cancel.
    let dir2 = tempfile::tempdir().expect("dir2");
    let mut cluster2 = Cluster::open_three(dir2.path());
    let (leader2, _healthy2, follower2) = setup_lagging_follower(&mut cluster2, 6, 16384);
    let start2 = capture_start_frame(&mut cluster2, leader2, follower2);
    let (_, _, term2, sid2) = snap_wire_header(&start2).expect("hdr");
    let lhandle2 = cluster2
        .nodes
        .get(&leader2)
        .expect("leader2")
        .handle()
        .clone();
    let cancelled_before = lhandle2.snapshot_stats().outbound_cancelled;
    let bogus = build_ack_frame(follower2, leader2, term2, sid2, 999_999, 0, false);
    lhandle2
        .receive(follower2, bogus, Instant::now() + Duration::from_secs(5))
        .expect("mismatched Ack ignored cleanly");
    assert_eq!(
        lhandle2.snapshot_stats().outbound_cancelled,
        cancelled_before,
        "mismatched Ack(max_chunk_bytes=0) must never cancel an active outbound snapshot"
    );
}

/// Regression (R2 V2 #3, P2): A delayed/replayed `Frame::Start` for the SAME `(from, term,
/// stream_id)` arriving after `expected_seq >= 1` is ignored as a stale duplicate without
/// cancelling the active install, emitting `Abort`, or spawning a zombie stream.
#[test]
fn streaming_snapshot_duplicate_start_after_chunk0_ignored_without_abort() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 10, 32768);
    let target_idx = cluster.applied_index(leader);

    cluster.heal(follower);
    let mut saved_start: Option<Vec<u8>> = None;
    let mut delivered_chunk0 = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !delivered_chunk0 {
        let moved = cluster.relay_once_with(|from, to, bytes| {
            if from == leader && to == follower {
                match snap_wire_kind(&bytes) {
                    Some(SNAP_KIND_START) if saved_start.is_none() => {
                        saved_start = Some(bytes.clone());
                    }
                    Some(SNAP_KIND_DATA) => {
                        if let Some((0, false, _)) = snap_data_info(&bytes) {
                            delivered_chunk0 = true;
                        } else {
                            return None;
                        }
                    }
                    _ => {}
                }
            }
            Some(bytes)
        });
        if moved == 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            cluster
                .signal
                .wait_timeout(left.min(Duration::from_millis(5)));
        }
    }
    let dup_start = saved_start.expect("captured Start");
    let fhandle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    let _ = fhandle.drain_all();
    let before = fhandle.snapshot_stats();
    assert!(before.inbound_chunks >= 1, "expected_seq must be >= 1");

    fhandle
        .receive(leader, dup_start, Instant::now() + Duration::from_secs(5))
        .expect("stale duplicate Start must return Ok");
    let after = fhandle.snapshot_stats();
    let emitted_abort = fhandle
        .drain_all()
        .unwrap_or_default()
        .iter()
        .any(|m| m.to == leader && snap_wire_kind(&m.bytes) == Some(SNAP_KIND_ABORT));
    assert_eq!(after.inbound_started, before.inbound_started);
    assert_eq!(after.inbound_cancelled, before.inbound_cancelled);
    assert!(!emitted_abort, "stale duplicate Start must not emit Abort");

    // Active transfer still completes cleanly without restart.
    assert!(
        cluster.pump_until(Duration::from_secs(20), |c| c.applied_index(follower)
            >= target_idx),
        "follower must complete active streaming snapshot after ignored duplicate Start"
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
}

/// Regression (R2 V2 #4, P2): While `cur_leader == 0` (before Raft learns an authenticated leader
/// via `Route::Control`), `Frame::Start` from any peer (including a non-leader member) is refused,
/// preventing non-leader hijack and ensuring clean recovery once Raft learns the true leader.
#[test]
fn streaming_snapshot_rejects_non_leader_start_while_leader_unknown_and_recovers() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, non_leader, follower) = setup_lagging_follower(&mut cluster, 6, 16384);
    let leader_term = cluster
        .nodes
        .get(&leader)
        .expect("leader")
        .handle()
        .status()
        .expect("status")
        .term;
    let target_idx = cluster.applied_index(leader);

    let real_start = capture_start_frame(&mut cluster, leader, follower);
    cluster.partition(follower);
    let fhandle = cluster
        .nodes
        .get(&follower)
        .expect("follower")
        .handle()
        .clone();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let _ = cluster.relay_once();
        if fhandle
            .status()
            .is_ok_and(|s| s.leader == 0 && s.term == leader_term)
        {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        cluster
            .signal
            .wait_timeout(left.min(Duration::from_millis(5)));
    }
    let fstatus = fhandle.status().expect("follower status");
    assert_eq!(fstatus.term, leader_term);
    assert_eq!(fstatus.leader, 0);

    // Non-leader Start while `cur_leader == 0` must be rejected (`inbound_started == 0`).
    let mut hijack_start = real_start.clone();
    hijack_start[24..32].copy_from_slice(&non_leader.to_le_bytes());
    hijack_start[48..56].copy_from_slice(&88_888u64.to_le_bytes());
    recompute_frame_checksum(&mut hijack_start);
    let _ = fhandle.receive(
        non_leader,
        hijack_start,
        Instant::now() + Duration::from_secs(5),
    );
    assert_eq!(
        fhandle.snapshot_stats().inbound_started,
        0,
        "non-leader Start while cur_leader == 0 must be refused"
    );

    // Real leader's Start while `cur_leader == 0` also waits for Route::Control leader recognition.
    let _ = fhandle.receive(leader, real_start, Instant::now() + Duration::from_secs(5));
    assert_eq!(
        fhandle.snapshot_stats().inbound_started,
        0,
        "Start while cur_leader == 0 must wait for authenticated Raft leader on Route::Control"
    );

    // Once healed, Route::Control heartbeat establishes `cur_leader == leader` and snapshot completes!
    cluster.heal(follower);
    assert!(
        cluster.pump_until(Duration::from_secs(20), |c| c.applied_index(follower)
            >= target_idx),
        "follower must learn real leader and install snapshot cleanly after healing"
    );
    assert_eq!(
        wait_for_zero_images_held(&cluster.signal, Duration::from_secs(5)),
        0
    );
}

/// Regression (R2 V2 #5, P2): Enqueuing a newer `Route::Log` snapshot frame (`Data(0)`) while a
/// stale `Frame::Start` retransmit is still sitting in `outgoing.messages` replaces the stale
/// frame in place instead of silently dropping `Data(0)` via `SnapshotEnqueue::AlreadyQueued`.
#[test]
fn streaming_snapshot_newer_log_frame_replaces_stale_queued_start() {
    let _budget_lock = lock_budget();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cluster = Cluster::open_three(dir.path());
    let (leader, _healthy, follower) = setup_lagging_follower(&mut cluster, 8, 16384);

    let start = capture_start_frame(&mut cluster, leader, follower);
    let (_, _, term, sid) = snap_wire_header(&start).expect("hdr");
    let lhandle = cluster.nodes.get(&leader).expect("leader").handle().clone();

    // Wait just past one heartbeat_span (~35ms, below election_timeout) without draining `leader`
    // so a stale `Start` retransmit sits in `outgoing.messages`.
    let retransmit_wait = Instant::now() + Duration::from_millis(40);
    while Instant::now() < retransmit_wait {
        let left = retransmit_wait.saturating_duration_since(Instant::now());
        cluster
            .signal
            .wait_timeout(left.min(Duration::from_millis(5)));
    }

    let chunks_before = lhandle.snapshot_stats().outbound_chunks;
    let ack = build_ack_frame(follower, leader, term, sid, u64::MAX, 16384, false);
    lhandle
        .receive(follower, ack, Instant::now() + Duration::from_secs(5))
        .expect("StartAck received");

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && lhandle.snapshot_stats().outbound_chunks == chunks_before {
        let left = deadline.saturating_duration_since(Instant::now());
        cluster
            .signal
            .wait_timeout(left.min(Duration::from_millis(5)));
    }
    assert!(
        lhandle.snapshot_stats().outbound_chunks > chunks_before,
        "leader must advance outbound_chunks after StartAck"
    );

    let drained = lhandle.drain_all().unwrap_or_default();
    let queued_starts = drained
        .iter()
        .filter(|m| m.to == follower && snap_wire_kind(&m.bytes) == Some(SNAP_KIND_START))
        .count();
    let queued_datas = drained
        .iter()
        .filter(|m| m.to == follower && snap_wire_kind(&m.bytes) == Some(SNAP_KIND_DATA))
        .count();
    assert_eq!(
        queued_datas, 1,
        "new Data(0) must replace stale queued Start in outgoing (Start={queued_starts}, Data={queued_datas})"
    );
    assert_eq!(
        queued_starts, 0,
        "stale Start must be evicted when Data(0) replaces it"
    );
}
