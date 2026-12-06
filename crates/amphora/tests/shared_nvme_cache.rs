//! Behavioral integration tests for Phase 15 Item 15.2 (`docs/design/DISTRIBUTED.md` lines
//! 716–779: `S15.2.1`–`S15.2.3`) and `AC-MB.1.2` (`docs/requirements.toml`): Consistent-Hashed
//! Shared Distributed NVMe Cache over immutable chunk-mesh segments.
//!
//! Scenarios verified:
//! - **S15.2.1:** 500-caller AND 1,000-caller concurrent cold-stripe thundering-herd storms
//!   coalesce onto exact count `1` upstream chunk-mesh fetch (plus multi-stripe `1 x stripes`),
//!   with typed error fan-out, event-driven waiter cancellation, deadline timeout, bulkhead cap,
//!   and leader panic/abandonment recovery.
//! - **S15.2.2:** Killing 3 cache hosts mid-workload fails over cleanly to deterministic Maglev
//!   secondary hosts and/or the upstream chunk fetcher with `0` errors; atomic membership view
//!   swaps incur `0` query errors.
//! - **S15.2.3:** 100% load on 1 hot 4 KiB key across 64 cache hosts spills deterministically
//!   across primary + secondary + ring hosts respecting Mirrokni et al.'s `1.25x` bounded-load cap.
//! - **Maglev minimal disruption:** Adding or removing 1 of 100 cache hosts disrupts `<= 1.5%` of
//!   50,000 tested keys.
//! - **Cryptographic tamper detection:** Flipping 1 bit in cached backing bytes (disk file or RAM
//!   expectation / upstream) returns typed [`CacheError::DigestMismatch`], immediately evicts the
//!   corrupt entry, and fetches a verified clean block.
//! - **Two-tier SIEVE + `MemoryBudget`:** Scan-resistant eviction, exact `Use::Caches` byte
//!   accounting, live budget shrinking, circular disk spill/promotion, and zero leaked charges.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation
    )
)]

use std::collections::{BTreeMap, HashMap};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use amphora::chunk::manifest::{CodecKind, Placement, SealedKey, SegmentManifest};
use amphora::chunk::{SegmentId, StripeId};
use amphora::chunk_cache::{
    BlockDigest, BoundedLoadFactor, CacheBlockKey, CacheCluster, CacheClusterConfig, CacheError,
    CacheNode, CacheNodeConfig, CacheTier, CachedBlock, CancelToken, ChunkFetcher, DiskTierConfig,
    FetchSource, MAGLEV_COMPACT_TABLE_SIZE, MAGLEV_TABLE_SIZE, MaglevRing, MaglevView, MemoryCap,
    RouteRole, SieveCache, SieveCacheConfig, SingleFlight, SingleFlightConfig,
};
use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::reshard::NodeId;
use sha2::{Digest, Sha256};

const FOUR_KIB: u32 = 4_096;
const SIXTY_FOUR_KIB: u32 = 65_536;
const HANG_GUARD: Duration = Duration::from_secs(30);

/// Deterministic test memory budget readings that can be adjusted dynamically at runtime.
#[derive(Clone)]
struct TestReadings {
    inner: Arc<Mutex<Reading>>,
}

impl TestReadings {
    fn new(limit: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Reading {
                limit: Some(limit),
                resident: Some(0),
            })),
        }
    }

    fn set_limit(&self, limit: u64) {
        let mut guard = self.inner.lock().unwrap();
        guard.limit = Some(limit);
    }

    fn set_resident(&self, resident: u64) {
        let mut guard = self.inner.lock().unwrap();
        guard.resident = Some(resident);
    }
}

impl Readings for TestReadings {
    fn read(&self) -> Reading {
        *self.inner.lock().unwrap()
    }
}

fn test_budget(limit_bytes: u64) -> (Arc<Budget>, TestReadings) {
    let readings = TestReadings::new(limit_bytes);
    let budget = Budget::new(Box::new(readings.clone()));
    (budget, readings)
}

/// Independent deterministic payload oracle derived solely from `(segment_id, offset, len)`.
fn oracle_payload(key: CacheBlockKey) -> Vec<u8> {
    let len = usize::try_from(key.block_len()).unwrap();
    let seg = u128::from_be_bytes(key.segment_id().0);
    let mut seed = (seg as u64)
        ^ ((seg >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ (u64::from(key.block_offset()) << 32)
        ^ u64::from(key.block_len());
    let mut out = Vec::with_capacity(len);
    for idx in 0..len {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407 ^ (idx as u64));
        out.push((seed >> 56) as u8);
    }
    out
}

/// Independent FIPS 180-4 SHA-256 oracle computed directly with `sha2::Sha256`.
fn oracle_digest(bytes: &[u8]) -> BlockDigest {
    let raw: [u8; 32] = Sha256::digest(bytes).into();
    BlockDigest(raw)
}

fn make_key(seg: u128, offset: u32, len: u32) -> CacheBlockKey {
    CacheBlockKey::from_u128(seg, offset, len).unwrap()
}

fn make_node(
    node_id: u64,
    budget: Arc<Budget>,
    memory_cap: MemoryCap,
    disk: Option<DiskTierConfig>,
    shards: Option<NonZeroUsize>,
) -> Arc<CacheNode> {
    Arc::new(
        CacheNode::new(CacheNodeConfig {
            node_id: NodeId(node_id),
            cache: SieveCacheConfig {
                budget,
                memory_cap,
                disk,
                shards,
            },
            single_flight: SingleFlightConfig {
                shards,
                max_in_flight: None,
            },
        })
        .unwrap(),
    )
}

/// Mock upstream chunk-mesh fetcher recording exact per-key fetch counts and optional corruption.
struct CountingFetcher {
    per_key: Mutex<HashMap<CacheBlockKey, usize>>,
    corrupt_once: AtomicBool,
}

impl CountingFetcher {
    fn new() -> Self {
        Self {
            per_key: Mutex::new(HashMap::new()),
            corrupt_once: AtomicBool::new(false),
        }
    }

    fn key_fetches(&self, key: CacheBlockKey) -> usize {
        *self.per_key.lock().unwrap().get(&key).unwrap_or(&0)
    }

    fn arm_corrupt_once(&self) {
        self.corrupt_once.store(true, Ordering::SeqCst);
    }
}

impl ChunkFetcher for CountingFetcher {
    fn fetch(&self, key: CacheBlockKey) -> Result<Vec<u8>, CacheError> {
        *self.per_key.lock().unwrap().entry(key).or_insert(0) += 1;
        let mut bytes = oracle_payload(key);
        if self.corrupt_once.swap(false, Ordering::SeqCst) {
            bytes[0] ^= 0x01;
        }
        Ok(bytes)
    }
}

/// Fetcher that waits until `expected_waiters` have coalesced in `node.single_flight()` before
/// releasing the single upstream read, proving true simultaneous coalescing without sleeps.
struct CoalesceProofFetcher {
    fetches: AtomicUsize,
    node: Arc<CacheNode>,
    expected_waiters: u64,
    deadline: Instant,
}

impl ChunkFetcher for CoalesceProofFetcher {
    fn fetch(&self, key: CacheBlockKey) -> Result<Vec<u8>, CacheError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        while self.node.single_flight().stats().waiters_coalesced < self.expected_waiters
            && Instant::now() < self.deadline
        {
            thread::yield_now();
        }
        Ok(oracle_payload(key))
    }
}

/// Event-driven Condvar gate letting tests pause and release an in-flight upstream fetch cleanly.
struct GatedFetcher {
    fetches: AtomicUsize,
    entered: AtomicUsize,
    gate: (Mutex<bool>, Condvar),
    entered_cv: (Mutex<usize>, Condvar),
    fail_mode: AtomicBool,
}

impl GatedFetcher {
    fn new() -> Self {
        Self {
            fetches: AtomicUsize::new(0),
            entered: AtomicUsize::new(0),
            gate: (Mutex::new(false), Condvar::new()),
            entered_cv: (Mutex::new(0), Condvar::new()),
            fail_mode: AtomicBool::new(false),
        }
    }

    fn wait_until_entered(&self, count: usize) {
        let deadline = Instant::now() + HANG_GUARD;
        let mut guard = self.entered_cv.0.lock().unwrap();
        while *guard < count {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for {count} fetcher entries"
            );
            let (g, _) = self.entered_cv.1.wait_timeout(guard, left).unwrap();
            guard = g;
        }
    }

    fn release(&self) {
        let mut open = self.gate.0.lock().unwrap();
        *open = true;
        drop(open);
        self.gate.1.notify_all();
    }
}

impl ChunkFetcher for GatedFetcher {
    fn fetch(&self, key: CacheBlockKey) -> Result<Vec<u8>, CacheError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        self.entered.fetch_add(1, Ordering::SeqCst);
        {
            let mut n = self.entered_cv.0.lock().unwrap();
            *n += 1;
            drop(n);
            self.entered_cv.1.notify_all();
        }
        let deadline = Instant::now() + HANG_GUARD;
        let mut open = self.gate.0.lock().unwrap();
        while !*open {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(CacheError::TimedOut);
            }
            let (g, _) = self.gate.1.wait_timeout(open, left).unwrap();
            open = g;
        }
        drop(open);
        if self.fail_mode.load(Ordering::SeqCst) {
            return Err(CacheError::Upstream {
                detail: "simulated chunk-mesh outage".to_owned(),
            });
        }
        Ok(oracle_payload(key))
    }
}

fn run_thundering_herd_storm(caller_count: usize, segment_id: u128) {
    let (budget, _readings) = test_budget(64 << 20);
    let node = make_node(1, budget, MemoryCap::BudgetOnly, None, None);
    let key = make_key(segment_id, 0, SIXTY_FOUR_KIB);
    let expected_bytes = oracle_payload(key);
    let expected_digest = oracle_digest(&expected_bytes);

    let fetcher = Arc::new(CoalesceProofFetcher {
        fetches: AtomicUsize::new(0),
        node: Arc::clone(&node),
        expected_waiters: u64::try_from(caller_count - 1).unwrap(),
        deadline: Instant::now() + HANG_GUARD,
    });
    let barrier = Arc::new(Barrier::new(caller_count));
    let leader_count = Arc::new(AtomicUsize::new(0));
    let coalesced_count = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(caller_count);
    for _ in 0..caller_count {
        let node = Arc::clone(&node);
        let fetcher = Arc::clone(&fetcher);
        let barrier = Arc::clone(&barrier);
        let leader_count = Arc::clone(&leader_count);
        let coalesced_count = Arc::clone(&coalesced_count);
        let expected_bytes = expected_bytes.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            let res = node
                .get_or_fetch(key, expected_digest, fetcher.as_ref(), None, None)
                .expect("every cold-storm caller must succeed");
            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
            match res.source {
                FetchSource::UpstreamLeader => {
                    leader_count.fetch_add(1, Ordering::SeqCst);
                }
                FetchSource::UpstreamCoalesced => {
                    coalesced_count.fetch_add(1, Ordering::SeqCst);
                }
                other => panic!("unexpected source during cold storm: {other:?}"),
            }
        }));
    }

    for h in handles {
        h.join().expect("caller thread must not panic");
    }

    assert_eq!(
        fetcher.fetches.load(Ordering::SeqCst),
        1,
        "N={caller_count} simultaneous callers must trigger EXACTLY 1 upstream fetch"
    );
    assert_eq!(leader_count.load(Ordering::SeqCst), 1);
    assert_eq!(coalesced_count.load(Ordering::SeqCst), caller_count - 1);
    let sf_stats = node.single_flight().stats();
    assert_eq!(sf_stats.leaders_started, 1);
    assert_eq!(sf_stats.waiters_coalesced, (caller_count - 1) as u64);
    assert_eq!(node.single_flight().active_flights(), 0);

    // Follow-up read hits local RAM SIEVE cache with zero extra upstream fetches.
    let warm = node
        .get_or_fetch(key, expected_digest, fetcher.as_ref(), None, None)
        .unwrap();
    assert_eq!(warm.source, FetchSource::MemoryHit);
    assert_eq!(warm.bytes.as_ref(), expected_bytes.as_slice());
    assert_eq!(fetcher.fetches.load(Ordering::SeqCst), 1);
}

/// S15.2.1: BOTH 500-caller AND 1,000-caller concurrent cold-stripe storms trigger exact count = 1
/// upstream chunk-mesh fetch and deliver bit-exact verified bytes to all callers.
#[test]
fn s15_2_1_thundering_herd_500_and_1000_callers_coalesce_to_exact_one_fetch() {
    run_thundering_herd_storm(500, 0x0015_0201_0500);
    run_thundering_herd_storm(1_000, 0x0015_0201_1000);
}

/// S15.2.1 (multi-stripe): 1,000 concurrent callers across 4 distinct cold 64 KiB stripes trigger
/// exact count = 4 upstream fetches (`1 x stripe_count`, not `1,000x`).
#[test]
fn s15_2_1_multi_stripe_1000_callers_fetches_exact_one_per_stripe() {
    let stripes: usize = 4;
    let callers_per_stripe: usize = 250;
    let total_callers = stripes * callers_per_stripe;

    let (budget, _readings) = test_budget(64 << 20);
    let node = make_node(7, budget, MemoryCap::BudgetOnly, None, None);
    let keys: Vec<CacheBlockKey> = (0..stripes)
        .map(|s| make_key(0x57A1_0000 + (s as u128), 0, SIXTY_FOUR_KIB))
        .collect();
    let payloads: Vec<(Vec<u8>, BlockDigest)> = keys
        .iter()
        .map(|&k| {
            let p = oracle_payload(k);
            let d = oracle_digest(&p);
            (p, d)
        })
        .collect();

    let fetcher = Arc::new(CoalesceProofFetcher {
        fetches: AtomicUsize::new(0),
        node: Arc::clone(&node),
        expected_waiters: (total_callers - stripes) as u64,
        deadline: Instant::now() + HANG_GUARD,
    });
    let barrier = Arc::new(Barrier::new(total_callers));

    let mut handles = Vec::with_capacity(total_callers);
    for idx in 0..total_callers {
        let stripe_idx = idx % stripes;
        let key = keys[stripe_idx];
        let (expected_bytes, expected_digest) = payloads[stripe_idx].clone();
        let node = Arc::clone(&node);
        let fetcher = Arc::clone(&fetcher);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let res = node
                .get_or_fetch(key, expected_digest, fetcher.as_ref(), None, None)
                .unwrap();
            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(fetcher.fetches.load(Ordering::SeqCst), stripes);
    assert_eq!(node.single_flight().active_flights(), 0);
}

/// S15.2.1 (fault & cancellation safety): upstream error fan-out, event-driven waiter cancellation
/// without stalling leader/siblings, waiter deadline timeout, bulkhead cap, and leader panic
/// abandonment recovery without wedging waiters.
#[test]
fn s15_2_1_single_flight_errors_cancellation_timeout_bulkhead_and_leader_abandonment() {
    // 1. Upstream error fan-out across 64 concurrent callers triggers 1 fetch and clean recovery.
    {
        let (budget, _readings) = test_budget(32 << 20);
        let node = make_node(1, budget, MemoryCap::BudgetOnly, None, None);
        let key = make_key(0xE440_0001, 0, FOUR_KIB);
        let expected_bytes = oracle_payload(key);
        let expected_digest = oracle_digest(&expected_bytes);

        let gated = Arc::new(GatedFetcher::new());
        gated.fail_mode.store(true, Ordering::SeqCst);
        let n = 64;
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = Vec::with_capacity(n);
        for _ in 0..n {
            let node = Arc::clone(&node);
            let gated = Arc::clone(&gated);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                node.get_or_fetch(key, expected_digest, gated.as_ref(), None, None)
            }));
        }
        gated.wait_until_entered(1);
        let wait_deadline = Instant::now() + HANG_GUARD;
        while node.single_flight().stats().waiters_coalesced < (n - 1) as u64
            && Instant::now() < wait_deadline
        {
            thread::yield_now();
        }
        gated.release();
        for h in handles {
            let res = h.join().unwrap();
            assert!(matches!(res, Err(CacheError::Upstream { .. })));
        }
        assert_eq!(gated.fetches.load(Ordering::SeqCst), 1);
        assert_eq!(node.single_flight().active_flights(), 0);

        // Once upstream recovers, next read succeeds cleanly (no sticky error).
        gated.fail_mode.store(false, Ordering::SeqCst);
        let recovered = node
            .get_or_fetch(key, expected_digest, gated.as_ref(), None, None)
            .unwrap();
        assert_eq!(recovered.bytes.as_ref(), expected_bytes.as_slice());
        assert_eq!(gated.fetches.load(Ordering::SeqCst), 2);
    }

    // 2. Event-driven waiter cancellation & timeout while leader stays in flight.
    {
        let (budget, _readings) = test_budget(32 << 20);
        let node = make_node(2, budget, MemoryCap::BudgetOnly, None, None);
        let key = make_key(0xCA0C_0002, 0, FOUR_KIB);
        let expected_bytes = oracle_payload(key);
        let expected_digest = oracle_digest(&expected_bytes);
        let gated = Arc::new(GatedFetcher::new());

        // Start leader and wait until it is inside `fetch()`.
        let leader = {
            let node = Arc::clone(&node);
            let gated = Arc::clone(&gated);
            thread::spawn(move || {
                node.get_or_fetch(key, expected_digest, gated.as_ref(), None, None)
            })
        };
        gated.wait_until_entered(1);

        // Attach 8 cancellable waiters, 8 uncancelled waiters, and 1 short-deadline waiter.
        let cancel_tokens: Vec<CancelToken> = (0..8).map(|_| CancelToken::new()).collect();
        let mut cancelled_handles = Vec::with_capacity(8);
        for tok in &cancel_tokens {
            let node = Arc::clone(&node);
            let gated = Arc::clone(&gated);
            let tok = tok.clone();
            cancelled_handles.push(thread::spawn(move || {
                node.get_or_fetch(key, expected_digest, gated.as_ref(), Some(&tok), None)
            }));
        }
        let mut healthy_handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let node = Arc::clone(&node);
            let gated = Arc::clone(&gated);
            healthy_handles.push(thread::spawn(move || {
                node.get_or_fetch(key, expected_digest, gated.as_ref(), None, None)
            }));
        }

        let wait_deadline = Instant::now() + HANG_GUARD;
        while node.single_flight().stats().waiters_coalesced < 16 && Instant::now() < wait_deadline
        {
            thread::yield_now();
        }

        // Timed-out waiter exits with `TimedOut` while leader is still blocked.
        let timed_out = node.get_or_fetch(
            key,
            expected_digest,
            gated.as_ref(),
            None,
            Some(Instant::now() + Duration::from_millis(10)),
        );
        assert_eq!(timed_out, Err(CacheError::TimedOut));

        // Cancel all 8 cancellable waiters; they must exit immediately BEFORE leader releases.
        for tok in &cancel_tokens {
            tok.cancel();
        }
        for h in cancelled_handles {
            assert_eq!(h.join().unwrap(), Err(CacheError::Cancelled));
        }

        // Release leader: leader + all 8 healthy waiters succeed bit-exact.
        gated.release();
        let leader_res = leader.join().unwrap().unwrap();
        assert_eq!(leader_res.bytes.as_ref(), expected_bytes.as_slice());
        assert_eq!(leader_res.source, FetchSource::UpstreamLeader);
        for h in healthy_handles {
            let res = h.join().unwrap().unwrap();
            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
            assert_eq!(res.source, FetchSource::UpstreamCoalesced);
        }
        assert_eq!(gated.fetches.load(Ordering::SeqCst), 1);
        assert_eq!(node.single_flight().active_flights(), 0);
    }

    // 3. Leader panic / abandonment wakes waiters immediately and a surviving waiter takes over.
    {
        let sf = Arc::new(SingleFlight::new(SingleFlightConfig {
            shards: NonZeroUsize::new(4),
            max_in_flight: NonZeroUsize::new(2),
        }));
        let key = make_key(0xABA0_0003, 0, FOUR_KIB);
        let expected_bytes = oracle_payload(key);
        let expected_digest = oracle_digest(&expected_bytes);

        let leader_in = Arc::new((Mutex::new(false), Condvar::new()));
        let release_panic = Arc::new((Mutex::new(false), Condvar::new()));

        let leader = {
            let sf = Arc::clone(&sf);
            let leader_in = Arc::clone(&leader_in);
            let release_panic = Arc::clone(&release_panic);
            thread::spawn(move || {
                let _ = sf.execute(key, expected_digest, None, None, || {
                    {
                        let mut entered = leader_in.0.lock().unwrap();
                        *entered = true;
                        drop(entered);
                        leader_in.1.notify_all();
                    }
                    let mut go = release_panic.0.lock().unwrap();
                    while !*go {
                        go = release_panic.1.wait(go).unwrap();
                    }
                    panic!("simulated leader abort mid-fetch");
                });
            })
        };

        {
            let mut entered = leader_in.0.lock().unwrap();
            while !*entered {
                entered = leader_in.1.wait(entered).unwrap();
            }
        }

        let takeover_fetches = Arc::new(AtomicUsize::new(0));
        let mut waiters = Vec::with_capacity(16);
        for _ in 0..16 {
            let sf = Arc::clone(&sf);
            let takeover_fetches = Arc::clone(&takeover_fetches);
            let expected_bytes = expected_bytes.clone();
            waiters.push(thread::spawn(move || {
                let outcome = sf
                    .execute(key, expected_digest, None, None, || {
                        takeover_fetches.fetch_add(1, Ordering::SeqCst);
                        Ok(CachedBlock::from_vec(expected_bytes.clone()))
                    })
                    .expect("surviving waiter must take over cleanly without wedging");
                assert_eq!(outcome.bytes.as_ref(), expected_bytes.as_slice());
            }));
        }

        let wait_deadline = Instant::now() + HANG_GUARD;
        while sf.stats().waiters_coalesced < 16 && Instant::now() < wait_deadline {
            thread::yield_now();
        }

        // Trigger leader panic; LeaderGuard::drop must abandon and wake all 16 waiters.
        {
            let mut go = release_panic.0.lock().unwrap();
            *go = true;
            drop(go);
            release_panic.1.notify_all();
        }
        assert!(
            leader.join().is_err(),
            "leader thread was expected to panic"
        );

        for w in waiters {
            w.join().unwrap();
        }
        assert_eq!(sf.stats().leader_abandonments, 1);
        assert!(
            takeover_fetches.load(Ordering::SeqCst) >= 1,
            "at least one surviving waiter must execute the replacement fetch"
        );
        assert_eq!(sf.active_flights(), 0);
    }

    // 4. Bulkhead `max_in_flight` cap refuses excess distinct cold keys while allowing coalescing.
    {
        let sf = Arc::new(SingleFlight::new(SingleFlightConfig {
            shards: NonZeroUsize::new(4),
            max_in_flight: NonZeroUsize::new(2),
        }));
        let k1 = make_key(101, 0, FOUR_KIB);
        let k2 = make_key(102, 0, FOUR_KIB);
        let k3 = make_key(103, 0, FOUR_KIB);
        let d1 = oracle_digest(&oracle_payload(k1));
        let d2 = oracle_digest(&oracle_payload(k2));
        let d3 = oracle_digest(&oracle_payload(k3));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));

        let spawn_held = |k: CacheBlockKey, d: BlockDigest| {
            let sf = Arc::clone(&sf);
            let gate = Arc::clone(&gate);
            thread::spawn(move || {
                sf.execute(k, d, None, None, || {
                    let mut open = gate.0.lock().unwrap();
                    while !*open {
                        open = gate.1.wait(open).unwrap();
                    }
                    Ok(CachedBlock::from_vec(oracle_payload(k)))
                })
            })
        };
        let h1 = spawn_held(k1, d1);
        let h2 = spawn_held(k2, d2);
        let wait_deadline = Instant::now() + HANG_GUARD;
        while sf.active_flights() < 2 && Instant::now() < wait_deadline {
            thread::yield_now();
        }

        // 3rd distinct cold key is refused by bulkhead cap.
        let refused = sf.execute(k3, d3, None, None, || {
            Ok(CachedBlock::from_vec(oracle_payload(k3)))
        });
        assert_eq!(refused, Err(CacheError::InFlightLimitExceeded { limit: 2 }));

        // Release held flights and confirm clean teardown.
        {
            let mut open = gate.0.lock().unwrap();
            *open = true;
            drop(open);
            gate.1.notify_all();
        }
        assert!(h1.join().unwrap().is_ok());
        assert!(h2.join().unwrap().is_ok());
        assert_eq!(sf.active_flights(), 0);
    }
}

/// S15.2.2: Marking 3 cache hosts dead mid-workload fails over cleanly to deterministic Maglev
/// secondary hosts / upstream chunk fetcher with `0` user-visible errors, and atomic membership
/// view updates incur `0` query errors.
#[test]
fn s15_2_2_cache_host_failover_3_dead_hosts_and_atomic_view_swap_zero_errors() {
    let (budget, _readings) = test_budget(256 << 20);
    let host_count: u64 = 16;
    let hosts: Vec<Arc<CacheNode>> = (1..=host_count)
        .map(|id| make_node(id, Arc::clone(&budget), MemoryCap::BudgetOnly, None, None))
        .collect();
    let cluster = Arc::new(
        CacheCluster::new(
            hosts.clone(),
            CacheClusterConfig {
                table_size: MAGLEV_COMPACT_TABLE_SIZE,
                bounded_load: BoundedLoadFactor::default(),
            },
        )
        .unwrap(),
    );
    let fetcher = Arc::new(CountingFetcher::new());

    // Deterministic failover oracle: pick a key, verify primary serves it, kill primary, verify
    // exact Maglev secondary serves the very next read with 0 errors.
    let probe_key = make_key(0xFA11_0001, 0, FOUR_KIB);
    let probe_bytes = oracle_payload(probe_key);
    let probe_digest = oracle_digest(&probe_bytes);
    let (primary_id, secondary_id) = cluster.route_pair(probe_key).unwrap().unwrap();
    assert_ne!(primary_id, secondary_id);

    let first = cluster
        .read_block(probe_key, probe_digest, fetcher.as_ref(), None, None)
        .unwrap();
    assert_eq!(first.served_by, Some(primary_id));
    assert_eq!(first.role, RouteRole::Primary);
    assert_eq!(first.bytes.as_ref(), probe_bytes.as_slice());

    // Kill primary (host #1 of 3) -> deterministic failover directly to secondary!
    assert!(cluster.kill_node(primary_id).unwrap());
    let after_kill = cluster
        .read_block(probe_key, probe_digest, fetcher.as_ref(), None, None)
        .unwrap();
    assert_eq!(after_kill.served_by, Some(secondary_id));
    assert_eq!(after_kill.bytes.as_ref(), probe_bytes.as_slice());
    assert!(cluster.revive_node(primary_id).unwrap());

    // Prepare 160 distinct 4 KiB blocks for concurrent mixed workload while killing 3 cache hosts.
    let workload_keys: Arc<Vec<(CacheBlockKey, Vec<u8>, BlockDigest)>> = Arc::new(
        (0..160u128)
            .map(|i| {
                let k = make_key(0x0052_0000 + i, (i as u32) * FOUR_KIB, FOUR_KIB);
                let p = oracle_payload(k);
                let d = oracle_digest(&p);
                (k, p, d)
            })
            .collect(),
    );

    // Pre-warm half of the blocks on their primaries.
    for (k, p, d) in workload_keys.iter().take(80) {
        let res = cluster
            .read_block(*k, *d, fetcher.as_ref(), None, None)
            .unwrap();
        assert_eq!(res.bytes.as_ref(), p.as_slice());
    }

    let reader_threads: usize = 12;
    let reads_per_phase: usize = 100;
    let phases: usize = 5;
    let phase_barrier = Arc::new(Barrier::new(reader_threads + 1));
    let completed_reads = Arc::new(AtomicUsize::new(0));
    let error_count = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(reader_threads);
    for tid in 0..reader_threads {
        let cluster = Arc::clone(&cluster);
        let fetcher = Arc::clone(&fetcher);
        let workload_keys = Arc::clone(&workload_keys);
        let phase_barrier = Arc::clone(&phase_barrier);
        let completed_reads = Arc::clone(&completed_reads);
        let error_count = Arc::clone(&error_count);
        handles.push(thread::spawn(move || {
            let mut handle = cluster.handle().unwrap();
            for phase in 0..phases {
                phase_barrier.wait();
                for step in 0..reads_per_phase {
                    let idx =
                        (tid * 37 + (phase * reads_per_phase + step) * 13) % workload_keys.len();
                    let (key, expected_bytes, expected_digest) = &workload_keys[idx];
                    match handle.read_block(*key, *expected_digest, fetcher.as_ref(), None, None) {
                        Ok(res) => {
                            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
                            completed_reads.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            error_count.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }
            }
            // Final read confirms handle observes the latest swapped membership epoch.
            let (key, expected_bytes, expected_digest) = &workload_keys[tid % workload_keys.len()];
            let res = handle
                .read_block(*key, *expected_digest, fetcher.as_ref(), None, None)
                .unwrap();
            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
            assert!(handle.cached_epoch() >= 2);
        }));
    }

    // Phase 0: baseline reads with all 16 cache hosts alive.
    phase_barrier.wait();

    // Phase 1: kill host #1 directly via `set_alive(false)` so readers encounter live
    // `NodeUnavailable` mid-read and fail over to the deterministic Maglev secondary.
    let kill_targets = [NodeId(3), NodeId(8), NodeId(14)];
    phase_barrier.wait();
    if let Some(node) = cluster.node(kill_targets[0]).unwrap() {
        node.set_alive(false);
    }

    // Phase 2: kill host #2 via cluster health update mid-workload.
    phase_barrier.wait();
    cluster.kill_node(kill_targets[1]).unwrap();

    // Phase 3: kill host #3 mid-workload.
    phase_barrier.wait();
    cluster.kill_node(kill_targets[2]).unwrap();

    // Phase 4: atomic membership view swap (remove the 3 dead hosts, add nodes 17 & 18)
    // concurrently while readers are actively executing reads through `ClusterHandle`.
    let mut updated_hosts: Vec<Arc<CacheNode>> = hosts
        .iter()
        .filter(|h| !kill_targets.contains(&h.node_id()))
        .cloned()
        .collect();
    updated_hosts.push(make_node(
        17,
        Arc::clone(&budget),
        MemoryCap::BudgetOnly,
        None,
        None,
    ));
    updated_hosts.push(make_node(
        18,
        Arc::clone(&budget),
        MemoryCap::BudgetOnly,
        None,
        None,
    ));
    let new_epoch = cluster.update_membership(updated_hosts.clone()).unwrap();
    assert_eq!(new_epoch, 2);
    phase_barrier.wait();
    // Perform a second live atomic swap (adding node 19) concurrently while Phase 4 reads run.
    updated_hosts.push(make_node(
        19,
        Arc::clone(&budget),
        MemoryCap::BudgetOnly,
        None,
        None,
    ));
    let live_epoch = cluster.update_membership(updated_hosts).unwrap();
    assert_eq!(live_epoch, 3);

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        error_count.load(Ordering::SeqCst),
        0,
        "killing 3 cache hosts + atomic view swap must cause ZERO user-visible errors"
    );
    assert_eq!(
        completed_reads.load(Ordering::SeqCst),
        reader_threads * reads_per_phase * phases
    );

    // Total cache outage (every remaining host killed) falls back cleanly to upstream fetcher.
    for id in 1..=19u64 {
        let _ = cluster.kill_node(NodeId(id)).unwrap();
    }
    let fallback = cluster
        .read_block(probe_key, probe_digest, fetcher.as_ref(), None, None)
        .unwrap();
    assert_eq!(fallback.served_by, None);
    assert_eq!(fallback.role, RouteRole::UpstreamFallback);
    assert_eq!(fallback.bytes.as_ref(), probe_bytes.as_slice());
}

/// S15.2.3: 100% load on a single hot 4 KiB key across 64 cache hosts spills deterministically
/// across primary + secondary + ring hosts respecting Mirrokni et al.'s `1.25x` bounded-load cap.
#[test]
fn s15_2_3_hot_partition_bounded_load_spill_respects_cap_across_64_hosts() {
    let nodes: Vec<NodeId> = (1..=64).map(NodeId).collect();
    let ring = MaglevRing::with_table_size(&nodes, MAGLEV_COMPACT_TABLE_SIZE).unwrap();
    let hot_key = make_key(0x0407_1007, 0, FOUR_KIB);
    let (primary, secondary) = ring.route_pair(hot_key).unwrap();
    assert_ne!(primary, secondary);

    // Part A: Deterministic step-by-step verification of Mirrokni et al. `ceil(1.25 * m / 64)`
    // across `m = 1..=256` simultaneous in-flight leases on the single hot 4 KiB key.
    let mut leases = Vec::with_capacity(256);
    let mut first_order: Vec<NodeId> = Vec::with_capacity(64);
    for m in 1..=256u64 {
        let lease = ring.acquire_bounded(hot_key).unwrap();
        if m == 1 {
            assert_eq!(lease.node_id(), primary);
            assert_eq!(lease.role(), RouteRole::Primary);
        } else if m == 2 {
            assert_eq!(lease.node_id(), secondary);
            assert_eq!(lease.role(), RouteRole::Secondary);
        }
        if m <= 64 {
            first_order.push(lease.node_id());
        }
        let expected_cap = BoundedLoadFactor::mirrokni_default()
            .load_cap(m, 64)
            .unwrap();
        for &nid in &nodes {
            let load = ring.node_load(nid).unwrap();
            assert!(
                load <= expected_cap,
                "at m={m}, node {nid:?} load {load} exceeded 1.25x cap {expected_cap}"
            );
        }
        leases.push(lease);
    }

    // At m = 256 across 64 hosts: average is 4.0, 1.25x cap is 5 -> NO host exceeds 5, and all
    // 64 hosts share load instead of melting `primary` with 256 requests.
    let final_cap = BoundedLoadFactor::mirrokni_default()
        .load_cap(256, 64)
        .unwrap();
    assert_eq!(final_cap, 5);
    let loads_at_256: Vec<u64> = nodes.iter().map(|&n| ring.node_load(n).unwrap()).collect();
    assert!(loads_at_256.iter().all(|&l| l <= final_cap));
    assert!(
        loads_at_256.iter().filter(|&&l| l > 0).count() >= 52,
        "hot key must spill across the ring instead of concentrating on one host"
    );
    assert_eq!(ring.total_load(), 256);

    // Releasing all leases restores exact zero load everywhere.
    drop(leases);
    assert_eq!(ring.total_load(), 0);
    assert!(nodes.iter().all(|&n| ring.node_load(n) == Some(0)));

    // Repeat the first 64 acquisitions: spill sequence must be 100% deterministic.
    let mut repeat_leases = Vec::with_capacity(64);
    let mut repeat_order = Vec::with_capacity(64);
    for _ in 0..64 {
        let lease = ring.acquire_bounded(hot_key).unwrap();
        repeat_order.push(lease.node_id());
        repeat_leases.push(lease);
    }
    assert_eq!(repeat_order, first_order);
    drop(repeat_leases);

    // Part B: End-to-end concurrent 128-thread 100%-hot-4KiB-key storm across a 64-host
    // `CacheCluster` with a gated upstream fetcher so requests genuinely overlap in flight.
    let (budget, _readings) = test_budget(256 << 20);
    let hosts: Vec<Arc<CacheNode>> = (1..=64u64)
        .map(|id| {
            make_node(
                id,
                Arc::clone(&budget),
                MemoryCap::BudgetOnly,
                None,
                NonZeroUsize::new(2),
            )
        })
        .collect();
    let cluster = Arc::new(
        CacheCluster::new(
            hosts.clone(),
            CacheClusterConfig {
                table_size: MAGLEV_COMPACT_TABLE_SIZE,
                bounded_load: BoundedLoadFactor::mirrokni_default(),
            },
        )
        .unwrap(),
    );
    let expected_bytes = oracle_payload(hot_key);
    let expected_digest = oracle_digest(&expected_bytes);
    let gated = Arc::new(GatedFetcher::new());

    let callers: usize = 128;
    let barrier = Arc::new(Barrier::new(callers + 1));
    let served_counts: Arc<Mutex<BTreeMap<NodeId, usize>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let mut handles = Vec::with_capacity(callers);
    for _ in 0..callers {
        let cluster = Arc::clone(&cluster);
        let gated = Arc::clone(&gated);
        let barrier = Arc::clone(&barrier);
        let served_counts = Arc::clone(&served_counts);
        let expected_bytes = expected_bytes.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            let res = cluster
                .read_block(hot_key, expected_digest, gated.as_ref(), None, None)
                .unwrap();
            assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
            let host = res.served_by.expect("must be served by a cache host");
            *served_counts.lock().unwrap().entry(host).or_insert(0) += 1;
        }));
    }

    barrier.wait();
    // Wait until EVERY single one of the 128 callers is simultaneously in flight across the
    // spilled hosts (each caller is either a single-flight leader paused in `gated.fetch()` or a
    // coalesced waiter on that host) BEFORE releasing the gate, guaranteeing zero sequential lease
    // reuse and zero scheduling flakiness.
    let wait_deadline = Instant::now() + HANG_GUARD;
    loop {
        let leaders = gated.entered.load(Ordering::SeqCst) as u64;
        let coalesced: u64 = hosts
            .iter()
            .map(|h| h.single_flight().stats().waiters_coalesced)
            .sum();
        if leaders + coalesced >= callers as u64 {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for all {callers} concurrent hot-key callers to overlap in flight (leaders={leaders}, coalesced={coalesced})"
        );
        thread::yield_now();
    }
    gated.release();

    for h in handles {
        h.join().unwrap();
    }

    let counts = served_counts.lock().unwrap();
    // Under Mirrokni et al. c = 1.25 (5/4), at least `floor(N / c) = floor(64 * 4 / 5) = 51`
    // distinct hosts participate when `m = 128` requests are simultaneously in flight.
    let min_expected_hosts = (64 * 4) / 5;
    assert!(
        counts.len() >= min_expected_hosts,
        "128 simultaneous hot-key reads across 64 hosts must spill across at least {min_expected_hosts} hosts, saw {}",
        counts.len()
    );
    assert_eq!(counts.values().sum::<usize>(), callers);
    assert!(counts.contains_key(&primary));
    assert!(counts.contains_key(&secondary));
    let max_on_any_host = counts.values().copied().max().unwrap_or(0);
    let max_allowed = usize::try_from(
        BoundedLoadFactor::mirrokni_default()
            .load_cap(callers as u64, 64)
            .unwrap(),
    )
    .unwrap();
    assert!(
        max_on_any_host <= max_allowed,
        "hot key spilled past bounded-load cap: max host served {max_on_any_host}, cap is {max_allowed}"
    );
}

/// Maglev minimal disruption: adding or removing 1 of 100 cache hosts disrupts `<= 1.5%` of
/// 50,000 tested keys, maintains tight balance across all 100 hosts, and validates boundaries.
#[test]
fn maglev_minimal_disruption_100_hosts_50000_keys_and_boundary_validation() {
    let nodes_100: Vec<NodeId> = (1..=100).map(NodeId).collect();
    let ring_100 = MaglevRing::new(&nodes_100).unwrap();
    assert_eq!(ring_100.table_size(), MAGLEV_TABLE_SIZE);

    let key_count: usize = 50_000;
    let keys: Vec<CacheBlockKey> = (0..key_count)
        .map(|i| {
            let seg = 0xAA00_0000 + ((i / 16) as u128);
            let off = ((i % 16) as u32) * FOUR_KIB;
            make_key(seg, off, FOUR_KIB)
        })
        .collect();

    let baseline: Vec<NodeId> = keys
        .iter()
        .map(|&k| ring_100.route_pair(k).unwrap().0)
        .collect();

    // Verify balanced distribution across all 100 hosts (expected ~500 keys/host).
    let mut per_host: HashMap<NodeId, usize> = HashMap::new();
    for &nid in &baseline {
        *per_host.entry(nid).or_insert(0) += 1;
    }
    assert_eq!(per_host.len(), 100);
    let min_keys = per_host.values().copied().min().unwrap();
    let max_keys = per_host.values().copied().max().unwrap();
    assert!(
        min_keys >= 400 && max_keys <= 600,
        "expected tight uniform balance around 500/host, got [{min_keys}, {max_keys}]"
    );

    // Removing 1 of 100 hosts (tested at start, middle, end) must disrupt <= 1.5% of 50,000 keys.
    let max_disrupted = (key_count * 15) / 1_000; // 750 keys = 1.500%
    for removed in [NodeId(1), NodeId(50), NodeId(100)] {
        let nodes_99: Vec<NodeId> = nodes_100
            .iter()
            .copied()
            .filter(|&n| n != removed)
            .collect();
        let ring_99 = MaglevRing::new(&nodes_99).unwrap();
        let disrupted = keys
            .iter()
            .zip(baseline.iter())
            .filter(|&(&k, &old)| ring_99.route_pair(k).unwrap().0 != old)
            .count();
        assert!(
            disrupted <= max_disrupted,
            "removing {removed:?} disrupted {disrupted}/{key_count} ({:.3}%), limit <= 1.5%",
            (disrupted as f64) * 100.0 / (key_count as f64)
        );
        assert!(
            disrupted >= 350,
            "non-vacuity: removing 1 of 100 hosts must remap its ~1% share, saw {disrupted}"
        );
    }

    // Adding 1 host (100 -> 101) must also disrupt <= 1.5% of 50,000 keys.
    let mut nodes_101 = nodes_100.clone();
    nodes_101.push(NodeId(101));
    let ring_101 = MaglevRing::new(&nodes_101).unwrap();
    let disrupted_add = keys
        .iter()
        .zip(baseline.iter())
        .filter(|&(&k, &old)| ring_101.route_pair(k).unwrap().0 != old)
        .count();
    assert!(
        disrupted_add <= max_disrupted,
        "adding NodeId(101) disrupted {disrupted_add}/{key_count} ({:.3}%), limit <= 1.5%",
        (disrupted_add as f64) * 100.0 / (key_count as f64)
    );
    assert!(disrupted_add >= 350);

    // Atomic `MaglevView` swap + `MaglevHandle` refresh.
    let view = Arc::new(
        MaglevView::with_table_size_and_factor(
            &nodes_100[..8],
            MAGLEV_COMPACT_TABLE_SIZE,
            BoundedLoadFactor::default(),
        )
        .unwrap(),
    );
    let mut handle = view.handle().unwrap();
    assert_eq!(handle.cached_epoch(), 1);
    assert_eq!(
        handle.route_pair(keys[0]).unwrap(),
        view.route_pair(keys[0]).unwrap()
    );
    let next_epoch = view.update(&nodes_100[..9]).unwrap();
    assert_eq!(next_epoch, 2);
    assert_eq!(
        handle.route_pair(keys[0]).unwrap(),
        view.route_pair(keys[0]).unwrap()
    );
    assert_eq!(handle.cached_epoch(), 2);

    // Boundary validation checks (zero panics, exact typed errors).
    assert_eq!(MaglevRing::new(&[]).unwrap_err(), CacheError::EmptyNodeSet);
    assert_eq!(
        MaglevRing::new(&[NodeId(5), NodeId(5)]).unwrap_err(),
        CacheError::DuplicateNode { node: NodeId(5) }
    );
    assert!(matches!(
        MaglevRing::with_table_size(&[NodeId(1), NodeId(2)], 100),
        Err(CacheError::InvalidTableSize { size: 100, .. })
    ));
    assert!(matches!(
        BoundedLoadFactor::new(3, 4),
        Err(CacheError::InvalidBoundedLoadFactor {
            numerator: 3,
            denominator: 4
        })
    ));
    assert!(matches!(
        BoundedLoadFactor::new(5, 0),
        Err(CacheError::InvalidBoundedLoadFactor {
            numerator: 5,
            denominator: 0
        })
    ));
    assert_eq!(
        CacheBlockKey::from_u128(1, 0, 0),
        Err(CacheError::InvalidBlockRange { offset: 0, len: 0 })
    );
    assert_eq!(
        CacheBlockKey::from_u128(1, u32::MAX, 1),
        Err(CacheError::InvalidBlockRange {
            offset: u64::from(u32::MAX),
            len: 1
        })
    );
}

/// Cryptographic tamper detection: flipping 1 bit in cached backing bytes causes typed
/// [`CacheError::DigestMismatch`] refusal, immediately evicts the corrupt entry, and fetches a
/// verified clean block from upstream (including `SegmentManifest`-derived keys/digests).
#[test]
fn cryptographic_tamper_detection_refuses_evicts_and_fetches_clean_block() {
    let dir = tempfile::tempdir().unwrap();
    let backing_path = dir.path().join("nvme_chunk_cache.bin");
    let one_entry = SieveCache::entry_footprint(FOUR_KIB).unwrap();
    // RAM fits strictly 2 blocks so inserting a 3rd evicts the oldest unvisited block to disk.
    let ram_cap = NonZeroU64::new(one_entry * 2).unwrap();
    let disk_cap = NonZeroU64::new(u64::from(FOUR_KIB) * 16).unwrap();

    let (budget, _readings) = test_budget(64 << 20);
    let node = make_node(
        42,
        Arc::clone(&budget),
        MemoryCap::Fixed(ram_cap),
        Some(DiskTierConfig {
            path: backing_path.clone(),
            capacity_bytes: disk_cap,
        }),
        NonZeroUsize::new(1),
    );
    let fetcher = CountingFetcher::new();

    // Build a real `SegmentManifest` committing the exact SHA-256 shard hashes.
    let seg = SegmentId(0xD16E_5700_0001u128.to_be_bytes());
    let key_a = CacheBlockKey::new(seg, 0, FOUR_KIB).unwrap();
    let key_b = CacheBlockKey::new(seg, FOUR_KIB, FOUR_KIB).unwrap();
    let key_c = CacheBlockKey::new(seg, FOUR_KIB * 2, FOUR_KIB).unwrap();
    let key_d = CacheBlockKey::new(seg, FOUR_KIB * 3, FOUR_KIB).unwrap();
    let shard_bytes = [
        oracle_payload(key_a),
        oracle_payload(key_b),
        oracle_payload(key_c),
        oracle_payload(key_d),
    ];
    let manifest = SegmentManifest {
        stripe: StripeId {
            segment: seg,
            generation: 1,
            attempt: [7u8; 16],
        },
        codec: CodecKind::Lrc4_2_1,
        payload_len: u64::from(FOUR_KIB) * 4,
        shard_len: u64::from(FOUR_KIB),
        digests: vec![0u32; 7],
        shard_hashes: vec![
            oracle_digest(&shard_bytes[0]).0,
            oracle_digest(&shard_bytes[1]).0,
            oracle_digest(&shard_bytes[2]).0,
            oracle_digest(&shard_bytes[3]).0,
            [0u8; 32],
            [0u8; 32],
            [0u8; 32],
        ],
        placement: Placement::spread(
            CodecKind::Lrc4_2_1,
            &(1..=7).map(NodeId).collect::<Vec<_>>(),
        )
        .unwrap(),
        key: SealedKey {
            record: vec![0u8; 40],
            tag: [0u8; 16],
            commitment: [0u8; 32],
        },
    };

    let (m_key_a, digest_a) = CacheBlockKey::for_manifest_shard(&manifest, 0).unwrap();
    let (m_key_b, digest_b) = CacheBlockKey::for_manifest_shard(&manifest, 1).unwrap();
    let (m_key_c, digest_c) = CacheBlockKey::for_manifest_shard(&manifest, 2).unwrap();
    let (m_key_d, digest_d) = CacheBlockKey::for_manifest_shard(&manifest, 3).unwrap();
    assert_eq!(m_key_a, key_a);
    assert_eq!(m_key_b, key_b);
    assert_eq!(m_key_c, key_c);
    assert_eq!(m_key_d, key_d);

    // Populate A, B, then C, D so A and B spill from RAM into the local NVMe disk file.
    node.warm(key_a, shard_bytes[0].clone(), digest_a).unwrap();
    node.warm(key_b, shard_bytes[1].clone(), digest_b).unwrap();
    node.warm(key_c, shard_bytes[2].clone(), digest_c).unwrap();
    node.warm(key_d, shard_bytes[3].clone(), digest_d).unwrap();

    let span_a = node
        .disk_block_span(key_a)
        .unwrap()
        .expect("block A must have spilled to disk tier");
    let span_b = node
        .disk_block_span(key_b)
        .unwrap()
        .expect("block B must have spilled to disk tier");
    assert_eq!(span_a.len, FOUR_KIB);
    assert_eq!(span_b.len, FOUR_KIB);

    // Part A: Flip 1 single bit inside block A's bytes in the real NVMe backing file on disk.
    flip_one_bit_on_disk(&backing_path, span_a.offset + 137);

    // Direct local read refuses with typed DigestMismatch AND immediately evicts corrupt block A.
    let err = node.read_local(key_a, digest_a).unwrap_err();
    assert!(
        matches!(err, CacheError::DigestMismatch { key, expected, actual }
            if key == key_a && expected == digest_a && actual != digest_a),
        "expected typed DigestMismatch, got {err:?}"
    );
    assert!(
        !node.cache().contains(key_a).unwrap(),
        "corrupt block A must be evicted immediately on digest mismatch"
    );
    assert_eq!(node.cache().stats().tamper_refusals, 1);

    // Subsequent `get_or_fetch` fetches clean verified block A from upstream and re-caches it.
    let healed_a = node
        .get_or_fetch(key_a, digest_a, &fetcher, None, None)
        .unwrap();
    assert_eq!(healed_a.source, FetchSource::UpstreamLeader);
    assert_eq!(healed_a.bytes.as_ref(), shard_bytes[0].as_slice());
    assert_eq!(fetcher.key_fetches(key_a), 1);
    let clean_hit = node.read_local(key_a, digest_a).unwrap().unwrap();
    assert_eq!(clean_hit.tier, CacheTier::Memory);
    assert_eq!(clean_hit.bytes.as_ref(), shard_bytes[0].as_slice());

    // Part B: Flip 1 single bit in block B on disk, then call `get_or_fetch` directly ->
    // refuses/evicts corrupt disk block and heals transparently from verified upstream.
    flip_one_bit_on_disk(&backing_path, span_b.offset + 2_048);
    let healed_b = node
        .get_or_fetch(key_b, digest_b, &fetcher, None, None)
        .unwrap();
    assert_eq!(
        healed_b.source,
        FetchSource::UpstreamAfterCorruption { coalesced: false }
    );
    assert_eq!(healed_b.bytes.as_ref(), shard_bytes[1].as_slice());
    assert_eq!(fetcher.key_fetches(key_b), 1);
    assert!(node.metrics().tamper_evictions >= 2);

    // Part C: RAM-tier digest mismatch refuses with typed DigestMismatch, evicts from RAM, and
    // releases its `MemoryBudget` charge.
    let (ram_budget, _ram_readings) = test_budget(64 << 20);
    let ram_cache = SieveCache::new(SieveCacheConfig {
        budget: Arc::clone(&ram_budget),
        memory_cap: MemoryCap::BudgetOnly,
        disk: None,
        shards: NonZeroUsize::new(1),
    })
    .unwrap();
    ram_cache
        .insert(key_a, CachedBlock::from_slice(&shard_bytes[0]), digest_a)
        .unwrap();
    assert_eq!(ram_cache.ram_len().unwrap(), 1);
    assert_eq!(ram_budget.held(Use::Caches), one_entry);

    let mut wrong_digest_bytes = digest_a.0;
    wrong_digest_bytes[31] ^= 0x01;
    let wrong_digest = BlockDigest(wrong_digest_bytes);
    let ram_err = ram_cache.get(key_a, wrong_digest).unwrap_err();
    assert!(matches!(ram_err, CacheError::DigestMismatch { key, .. } if key == key_a));
    assert_eq!(ram_cache.ram_len().unwrap(), 0);
    assert_eq!(ram_budget.held(Use::Caches), 0);

    // Part D: Tampered upstream chunk fetcher is refused before entering the cache.
    let key_t = make_key(0x0BAD_0001, 0, FOUR_KIB);
    let digest_t = oracle_digest(&oracle_payload(key_t));
    fetcher.arm_corrupt_once();
    let upstream_err = node
        .get_or_fetch(key_t, digest_t, &fetcher, None, None)
        .unwrap_err();
    assert!(matches!(
        upstream_err,
        CacheError::DigestMismatch { key, .. } if key == key_t
    ));
    assert!(!node.cache().contains(key_t).unwrap());
}

fn flip_one_bit_on_disk(path: &std::path::Path, offset: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut byte = [0u8; 1];
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0x01;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.flush().unwrap();
}

/// Two-tier SIEVE scan resistance, dynamic `MemoryBudget` enforcement & leak-free drop, and
/// circular disk-tier wrap-around with clean promotion back into RAM.
#[test]
fn sieve_scan_resistance_memory_budget_and_two_tier_disk_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let backing_path = dir.path().join("sieve_two_tier.bin");
    let one_entry = SieveCache::entry_footprint(FOUR_KIB).unwrap();
    let (budget, readings) = test_budget(one_entry * 8);

    {
        let cache = SieveCache::new(SieveCacheConfig {
            budget: Arc::clone(&budget),
            memory_cap: MemoryCap::BudgetOnly,
            disk: Some(DiskTierConfig {
                path: backing_path.clone(),
                capacity_bytes: NonZeroU64::new(u64::from(FOUR_KIB) * 8).unwrap(),
            }),
            shards: NonZeroUsize::new(1),
        })
        .unwrap();

        // Insert 4 hot blocks and read each once so SIEVE sets `visited = true`.
        let hot_keys: Vec<(CacheBlockKey, Vec<u8>, BlockDigest)> = (0..4u128)
            .map(|i| {
                let k = make_key(0xA000 + i, 0, FOUR_KIB);
                let p = oracle_payload(k);
                let d = oracle_digest(&p);
                cache.insert(k, CachedBlock::from_slice(&p), d).unwrap();
                let hit = cache.get(k, d).unwrap().unwrap();
                assert_eq!(hit.tier, CacheTier::Memory);
                (k, p, d)
            })
            .collect();

        // Insert 4 more blocks to fill RAM to exact capacity (8 blocks), then scan 8 one-hit
        // cold blocks: SIEVE sweeps past visited hot blocks (clearing their visited bit only
        // once needed) and evicts unvisited cold blocks to disk first.
        for i in 4..12u128 {
            let k = make_key(0xC000 + i, 0, FOUR_KIB);
            let p = oracle_payload(k);
            let d = oracle_digest(&p);
            cache.insert(k, CachedBlock::from_slice(&p), d).unwrap();
            // Keep hot keys touched during the scan as in a real OLTP + scan workload.
            let (hk, hp, hd) = &hot_keys[(i as usize) % hot_keys.len()];
            let hit = cache.get(*hk, *hd).unwrap().unwrap();
            assert_eq!(hit.tier, CacheTier::Memory);
            assert_eq!(hit.bytes.as_ref(), hp.as_slice());
        }

        // All 4 hot keys must remain resident in RAM despite the cold scan!
        for (hk, hp, hd) in &hot_keys {
            let hit = cache.get(*hk, *hd).unwrap().unwrap();
            assert_eq!(hit.tier, CacheTier::Memory);
            assert_eq!(hit.bytes.as_ref(), hp.as_slice());
        }
        assert!(cache.ram_bytes_used() <= one_entry * 8);
        assert_eq!(budget.held(Use::Caches), cache.ram_bytes_used());
        assert!(cache.stats().evictions >= 4);
        assert!(cache.stats().disk_spills >= 4);

        // Verify a recently spilled cold block reads cleanly from the disk tier and promotes to RAM.
        let spilled_key = make_key(0xC000 + 4, 0, FOUR_KIB);
        let spilled_bytes = oracle_payload(spilled_key);
        let spilled_digest = oracle_digest(&spilled_bytes);
        if cache.disk_block_span(spilled_key).unwrap().is_some() {
            let disk_hit = cache.get(spilled_key, spilled_digest).unwrap().unwrap();
            assert_eq!(disk_hit.tier, CacheTier::Disk);
            assert_eq!(disk_hit.bytes.as_ref(), spilled_bytes.as_slice());
            let promoted = cache.get(spilled_key, spilled_digest).unwrap().unwrap();
            assert_eq!(promoted.tier, CacheTier::Memory);
        }

        // Verify circular disk file never exceeds `capacity_bytes` even after heavy spill churn.
        for i in 100..130u128 {
            let k = make_key(0xD000 + i, 0, FOUR_KIB);
            let p = oracle_payload(k);
            let d = oracle_digest(&p);
            cache.insert(k, CachedBlock::from_slice(&p), d).unwrap();
        }
        let file_len = std::fs::metadata(&backing_path).unwrap().len();
        assert!(
            file_len <= u64::from(FOUR_KIB) * 8,
            "circular disk cache file grew to {file_len}, limit is {}",
            u64::from(FOUR_KIB) * 8
        );

        // Dynamic budget shrink: lowering live process budget to 2 entries forces eviction down
        // to <= 2 entries on the next insert; lowering below 1 entry refuses with typed error.
        readings.set_limit(one_entry * 2);
        let k_tight = make_key(0x7164_0001, 0, FOUR_KIB);
        let p_tight = oracle_payload(k_tight);
        let d_tight = oracle_digest(&p_tight);
        cache
            .insert(k_tight, CachedBlock::from_slice(&p_tight), d_tight)
            .unwrap();
        assert!(cache.ram_len().unwrap() <= 2);
        assert!(budget.held(Use::Caches) <= one_entry * 2);

        readings.set_limit(one_entry - 1);
        let k_too_big = make_key(0x7164_0002, 0, FOUR_KIB);
        let p_too_big = oracle_payload(k_too_big);
        let d_too_big = oracle_digest(&p_too_big);
        let refused = cache.insert(k_too_big, CachedBlock::from_slice(&p_too_big), d_too_big);
        assert!(matches!(
            refused,
            Err(CacheError::MemoryBudgetExceeded { .. })
        ));
    }

    // Dropping `SieveCache` releases 100% of its `Use::Caches` memory budget charge.
    assert_eq!(
        budget.held(Use::Caches),
        0,
        "SieveCache::drop must leak zero bytes in crate::memory::Budget"
    );
}

/// S15.2.2: A local NVMe disk-tier read I/O fault evicts the poisoned disk entry, increments
/// fault telemetry, and heals cleanly via single-flight upstream fetch; host-local bulkhead
/// refusals (`InFlightLimitExceeded`) transparently fail over to the Maglev secondary without
/// marking the busy primary dead.
#[test]
fn s15_2_2_disk_read_fault_evicts_heals_and_host_local_errors_failover() {
    // Part A: Disk-tier I/O fault (truncated backing file -> UnexpectedEof) evicts, counts, and heals.
    {
        let dir = tempfile::tempdir().unwrap();
        let backing_path = dir.path().join("fault_disk_cache.bin");
        let one_entry = SieveCache::entry_footprint(FOUR_KIB).unwrap();
        let (budget, _readings) = test_budget(64 << 20);
        let node = make_node(
            1,
            Arc::clone(&budget),
            MemoryCap::Fixed(NonZeroU64::new(one_entry).unwrap()),
            Some(DiskTierConfig {
                path: backing_path.clone(),
                capacity_bytes: NonZeroU64::new(1 << 20).unwrap(),
            }),
            NonZeroUsize::new(1),
        );
        let cluster = CacheCluster::new(
            vec![Arc::clone(&node)],
            CacheClusterConfig {
                table_size: MAGLEV_COMPACT_TABLE_SIZE,
                bounded_load: BoundedLoadFactor::default(),
            },
        )
        .unwrap();

        let key_a = make_key(0xF001, 0, FOUR_KIB);
        let key_b = make_key(0xF001, FOUR_KIB, FOUR_KIB);
        let bytes_a = oracle_payload(key_a);
        let bytes_b = oracle_payload(key_b);
        let dig_a = oracle_digest(&bytes_a);
        let dig_b = oracle_digest(&bytes_b);

        // Warm A then B so A spills to the local disk file.
        node.warm(key_a, bytes_a.clone(), dig_a).unwrap();
        node.warm(key_b, bytes_b.clone(), dig_b).unwrap();
        assert!(node.disk_block_span(key_a).unwrap().is_some());

        // Truncate backing file to 0 so reading A hits UnexpectedEof.
        OpenOptions::new()
            .write(true)
            .open(&backing_path)
            .unwrap()
            .set_len(0)
            .unwrap();

        // Direct local read returns typed Io, removes the poisoned disk index entry, and counts it.
        let local_err = node.read_local(key_a, dig_a).unwrap_err();
        assert!(matches!(local_err, CacheError::Io { .. }));
        assert_eq!(node.disk_block_span(key_a).unwrap(), None);
        assert_eq!(node.cache().stats().disk_read_errors, 1);
        assert_eq!(node.metrics().disk_read_faults, 1);

        // Re-spill A to disk, truncate again, and verify gateway `read_block` heals with 0 errors.
        node.warm(key_a, bytes_a.clone(), dig_a).unwrap();
        node.warm(key_b, bytes_b, dig_b).unwrap();
        assert!(node.disk_block_span(key_a).unwrap().is_some());
        OpenOptions::new()
            .write(true)
            .open(&backing_path)
            .unwrap()
            .set_len(0)
            .unwrap();

        let fetcher = CountingFetcher::new();
        for attempt in 0..3 {
            let res = cluster
                .read_block(key_a, dig_a, &fetcher, None, None)
                .expect("disk read fault must heal transparently via upstream");
            assert_eq!(res.bytes.as_ref(), bytes_a.as_slice());
            assert_eq!(res.served_by, Some(NodeId(1)));
            if attempt == 0 {
                assert_eq!(res.source, FetchSource::UpstreamLeader);
            } else {
                assert_eq!(res.source, FetchSource::MemoryHit);
            }
        }
        assert_eq!(fetcher.key_fetches(key_a), 1);
        assert!(node.is_alive());
        assert_eq!(node.disk_block_span(key_a).unwrap(), None);
        assert_eq!(node.cache().stats().disk_read_errors, 2);
        assert_eq!(node.metrics().disk_read_faults, 2);
    }

    // Part B: Host-local `InFlightLimitExceeded` on primary fails over cleanly to secondary
    // without marking the busy primary dead.
    {
        let (budget, _readings) = test_budget(64 << 20);
        let capped_node = |id: u64| {
            Arc::new(
                CacheNode::new(CacheNodeConfig {
                    node_id: NodeId(id),
                    cache: SieveCacheConfig {
                        budget: Arc::clone(&budget),
                        memory_cap: MemoryCap::BudgetOnly,
                        disk: None,
                        shards: NonZeroUsize::new(1),
                    },
                    single_flight: SingleFlightConfig {
                        shards: NonZeroUsize::new(1),
                        max_in_flight: NonZeroUsize::new(1),
                    },
                })
                .unwrap(),
            )
        };
        let n1 = capped_node(1);
        let n2 = capped_node(2);
        let cluster = Arc::new(
            CacheCluster::new(
                vec![Arc::clone(&n1), Arc::clone(&n2)],
                CacheClusterConfig {
                    table_size: MAGLEV_COMPACT_TABLE_SIZE,
                    // Generous factor so bounded-load routes both keys to the same primary,
                    // isolating the single-flight `InFlightLimitExceeded` failover path.
                    bounded_load: BoundedLoadFactor::new(10, 1).unwrap(),
                },
            )
            .unwrap(),
        );

        // Pick two keys that share the same primary host.
        let key_busy = make_key(0xB057_0001, 0, FOUR_KIB);
        let (primary_id, secondary_id) = cluster.route_pair(key_busy).unwrap().unwrap();
        assert_ne!(primary_id, secondary_id);
        let key_other = (2..1000u128)
            .map(|i| make_key(0xB057_0000 + i, 0, FOUR_KIB))
            .find(|&k| cluster.route_pair(k).unwrap().unwrap().0 == primary_id)
            .expect("must find second key mapping to same primary");

        let dig_busy = oracle_digest(&oracle_payload(key_busy));
        let bytes_other = oracle_payload(key_other);
        let dig_other = oracle_digest(&bytes_other);

        let gated = Arc::new(GatedFetcher::new());
        let holder = {
            let cluster = Arc::clone(&cluster);
            let gated = Arc::clone(&gated);
            thread::spawn(move || {
                cluster.read_block(key_busy, dig_busy, gated.as_ref(), None, None)
            })
        };
        gated.wait_until_entered(1);

        // Primary's single-flight bulkhead (max_in_flight=1) is saturated -> must fail over to secondary.
        let counting = CountingFetcher::new();
        let res = cluster
            .read_block(key_other, dig_other, &counting, None, None)
            .expect("InFlightLimitExceeded on primary must fail over to secondary");
        assert_eq!(res.bytes.as_ref(), bytes_other.as_slice());
        assert_eq!(res.served_by, Some(secondary_id));
        assert_eq!(res.failovers, 1);
        assert!(
            cluster.node(primary_id).unwrap().unwrap().is_alive(),
            "busy primary must remain alive after transient bulkhead failover"
        );

        gated.release();
        assert!(holder.join().unwrap().is_ok());
    }
}

/// AC-MB.1.2: Under external process RSS pressure (`resident > counted charges`), a refused
/// `SieveCache::insert` must abort eviction instead of self-wiping the RAM tier, preserving
/// exact `Use::Caches` accounting and recovering cleanly once external RSS subsides.
#[test]
fn ac_mb_1_2_sieve_external_resident_pressure_refuses_without_self_wipe() {
    let limit: u64 = 64 << 20;
    let one_entry = SieveCache::entry_footprint(FOUR_KIB).unwrap();
    let (budget, readings) = test_budget(limit);
    {
        let cache = SieveCache::new(SieveCacheConfig {
            budget: Arc::clone(&budget),
            memory_cap: MemoryCap::Fixed(NonZeroU64::new(16 << 20).unwrap()),
            disk: None,
            shards: NonZeroUsize::new(4),
        })
        .unwrap();

        for i in 0..100u32 {
            let key = make_key(0x51E0, i * FOUR_KIB, FOUR_KIB);
            let bytes = oracle_payload(key);
            let dig = oracle_digest(&bytes);
            cache
                .insert(key, CachedBlock::from_vec(bytes), dig)
                .unwrap();
        }
        assert_eq!(cache.ram_len().unwrap(), 100);
        assert_eq!(cache.ram_bytes_used(), 100 * one_entry);
        assert_eq!(budget.held(Use::Caches), 100 * one_entry);

        // Case A: Process RSS sits 1 KiB below limit (`resident > counted charges`).
        // Evicting `Use::Caches` shrinks `room` in lockstep without increasing headroom, so
        // insertion must abort immediately after detecting zero progress instead of wiping RAM.
        readings.set_resident(limit - 1_024);
        let key_over = make_key(0x51E0, 1_000 * FOUR_KIB, FOUR_KIB);
        let bytes_over = oracle_payload(key_over);
        let dig_over = oracle_digest(&bytes_over);
        let err = cache
            .insert(key_over, CachedBlock::from_vec(bytes_over), dig_over)
            .unwrap_err();
        assert!(matches!(err, CacheError::MemoryBudgetExceeded { .. }));
        let len_after_a = cache.ram_len().unwrap();
        assert!(
            len_after_a >= 99,
            "external resident pressure must not self-wipe RAM tier (left {len_after_a}/100)"
        );
        assert!(cache.stats().evictions <= 1);
        assert_eq!(cache.ram_bytes_used(), (len_after_a as u64) * one_entry);
        assert_eq!(budget.held(Use::Caches), cache.ram_bytes_used());

        // Case B: Process RSS exceeds limit (`room == 0`, shortfall > self_held) -> 0 evictions.
        let evictions_before_b = cache.stats().evictions;
        readings.set_resident(limit + (10 << 20));
        let key_over2 = make_key(0x51E0, 1_001 * FOUR_KIB, FOUR_KIB);
        let bytes_over2 = oracle_payload(key_over2);
        let dig_over2 = oracle_digest(&bytes_over2);
        let err2 = cache
            .insert(key_over2, CachedBlock::from_vec(bytes_over2), dig_over2)
            .unwrap_err();
        assert!(matches!(err2, CacheError::MemoryBudgetExceeded { .. }));
        assert_eq!(cache.ram_len().unwrap(), len_after_a);
        assert_eq!(cache.stats().evictions, evictions_before_b);
        assert_eq!(budget.held(Use::Caches), cache.ram_bytes_used());

        // Case C: Once external RSS subsides, new inserts succeed cleanly.
        readings.set_resident(0);
        let key_ok = make_key(0x51E0, 1_002 * FOUR_KIB, FOUR_KIB);
        let bytes_ok = oracle_payload(key_ok);
        let dig_ok = oracle_digest(&bytes_ok);
        cache
            .insert(key_ok, CachedBlock::from_vec(bytes_ok), dig_ok)
            .unwrap();
        assert_eq!(cache.ram_len().unwrap(), len_after_a + 1);
        assert_eq!(budget.held(Use::Caches), cache.ram_bytes_used());
    }
    assert_eq!(budget.held(Use::Caches), 0);
}

/// S15.2.1 & S15.2.2: During a total cache-tier outage (all cache hosts dead), `CacheCluster` and
/// `ClusterHandle` coalesce concurrent readers onto one upstream fetch and enforce the explicit
/// derived fallback `SingleFlightConfig` bulkhead (`CLAUDE.md §2`).
#[test]
fn s15_2_1_s15_2_2_total_cache_outage_fallback_coalesces_and_enforces_bulkhead() {
    // Part A: Leader held in upstream fetch during total outage coalesces a concurrent
    // `ClusterHandle` reader without issuing a second upstream fetch.
    {
        let (budget, _readings) = test_budget(64 << 20);
        let hosts: Vec<Arc<CacheNode>> = (1..=3u64)
            .map(|id| {
                make_node(
                    id,
                    Arc::clone(&budget),
                    MemoryCap::Fixed(NonZeroU64::new(1 << 20).unwrap()),
                    None,
                    NonZeroUsize::new(1),
                )
            })
            .collect();
        let cluster = Arc::new(
            CacheCluster::new(
                hosts,
                CacheClusterConfig {
                    table_size: MAGLEV_COMPACT_TABLE_SIZE,
                    bounded_load: BoundedLoadFactor::default(),
                },
            )
            .unwrap(),
        );
        for id in 1..=3u64 {
            assert!(cluster.kill_node(NodeId(id)).unwrap());
        }

        let key = make_key(0x0007_A6E0, 0, FOUR_KIB);
        let expected_bytes = oracle_payload(key);
        let expected_digest = oracle_digest(&expected_bytes);
        let gated = Arc::new(GatedFetcher::new());

        let leader = {
            let cluster = Arc::clone(&cluster);
            let gated = Arc::clone(&gated);
            thread::spawn(move || {
                cluster.read_block(key, expected_digest, gated.as_ref(), None, None)
            })
        };
        gated.wait_until_entered(1);

        // Concurrent `ClusterHandle` reader coalesces onto the in-flight outage leader instead of
        // calling `fetcher.fetch` a second time, exiting with `TimedOut` when its deadline expires.
        let mut handle = cluster.handle().unwrap();
        let timed_out = handle.read_block(
            key,
            expected_digest,
            gated.as_ref(),
            None,
            Some(Instant::now() + Duration::from_millis(15)),
        );
        assert_eq!(timed_out, Err(CacheError::TimedOut));
        assert_eq!(
            gated.fetches.load(Ordering::SeqCst),
            1,
            "coalesced outage reader must not trigger a second upstream fetch"
        );

        gated.release();
        let res = leader.join().unwrap().unwrap();
        assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
        assert_eq!(res.served_by, None);
        assert_eq!(res.role, RouteRole::UpstreamFallback);
        assert_eq!(res.source, FetchSource::UpstreamLeader);
        assert_eq!(gated.fetches.load(Ordering::SeqCst), 1);
    }

    // Part B: Explicit derived fallback bulkhead (`CLAUDE.md §2`): 2 hosts each capped at
    // `max_in_flight = 1` give the outage fallback an aggregate limit of 2 distinct cold keys.
    {
        let (budget, _readings) = test_budget(64 << 20);
        let capped_host = |id: u64| {
            Arc::new(
                CacheNode::new(CacheNodeConfig {
                    node_id: NodeId(id),
                    cache: SieveCacheConfig {
                        budget: Arc::clone(&budget),
                        memory_cap: MemoryCap::Fixed(NonZeroU64::new(1 << 20).unwrap()),
                        disk: None,
                        shards: NonZeroUsize::new(1),
                    },
                    single_flight: SingleFlightConfig {
                        shards: NonZeroUsize::new(1),
                        max_in_flight: NonZeroUsize::new(1),
                    },
                })
                .unwrap(),
            )
        };
        let cluster = Arc::new(
            CacheCluster::new(
                vec![capped_host(1), capped_host(2)],
                CacheClusterConfig {
                    table_size: MAGLEV_COMPACT_TABLE_SIZE,
                    bounded_load: BoundedLoadFactor::default(),
                },
            )
            .unwrap(),
        );
        assert!(cluster.kill_node(NodeId(1)).unwrap());
        assert!(cluster.kill_node(NodeId(2)).unwrap());

        let k1 = make_key(0x0007_B001, 0, FOUR_KIB);
        let k2 = make_key(0x0007_B002, 0, FOUR_KIB);
        let k3 = make_key(0x0007_B003, 0, FOUR_KIB);
        let b1 = oracle_payload(k1);
        let b2 = oracle_payload(k2);
        let d1 = oracle_digest(&b1);
        let d2 = oracle_digest(&b2);
        let d3 = oracle_digest(&oracle_payload(k3));
        let gated = Arc::new(GatedFetcher::new());

        let h1 = {
            let cluster = Arc::clone(&cluster);
            let gated = Arc::clone(&gated);
            thread::spawn(move || cluster.read_block(k1, d1, gated.as_ref(), None, None))
        };
        let h2 = {
            let cluster = Arc::clone(&cluster);
            let gated = Arc::clone(&gated);
            thread::spawn(move || cluster.read_block(k2, d2, gated.as_ref(), None, None))
        };
        gated.wait_until_entered(2);

        let refused = cluster.read_block(k3, d3, gated.as_ref(), None, None);
        assert_eq!(refused, Err(CacheError::InFlightLimitExceeded { limit: 2 }));
        assert_eq!(gated.fetches.load(Ordering::SeqCst), 2);

        gated.release();
        let r1 = h1.join().unwrap().unwrap();
        let r2 = h2.join().unwrap().unwrap();
        assert_eq!(r1.bytes.as_ref(), b1.as_slice());
        assert_eq!(r2.bytes.as_ref(), b2.as_slice());
        assert_eq!(r1.role, RouteRole::UpstreamFallback);
        assert_eq!(r2.role, RouteRole::UpstreamFallback);
    }
}

enum UpstreamFailureKind {
    Io,
    Upstream,
    MisplacedNodeUnavailable,
}

struct FailingUpstreamFetcher {
    calls: AtomicUsize,
    kind: UpstreamFailureKind,
}

impl ChunkFetcher for FailingUpstreamFetcher {
    fn fetch(&self, _key: CacheBlockKey) -> Result<Vec<u8>, CacheError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.kind {
            UpstreamFailureKind::Io => Err(CacheError::Io {
                op: "upstream chunk-mesh read",
                kind: std::io::ErrorKind::ConnectionReset,
                detail: "upstream reset by peer".to_owned(),
            }),
            UpstreamFailureKind::Upstream => Err(CacheError::Upstream {
                detail: "upstream chunk node unreachable".to_owned(),
            }),
            UpstreamFailureKind::MisplacedNodeUnavailable => {
                Err(CacheError::NodeUnavailable { node: NodeId(99) })
            }
        }
    }
}

/// S15.2.2 / CLAUDE.md §3 / §4: Upstream `ChunkFetcher` failures (including `CacheError::Io`,
/// `CacheError::Upstream`, or misplaced host-local variants) normalize at the fetch boundary to
/// `CacheError::Upstream` and trigger exact count = 1 upstream fetch on a 3-host cluster (never
/// `hosts + 1` failover amplification) while leaving all 3 cache hosts alive.
#[test]
fn s15_2_2_upstream_fetcher_errors_trigger_single_fetch_without_failover_amplification() {
    let (budget, _readings) = test_budget(64 << 20);
    let hosts: Vec<Arc<CacheNode>> = (1..=3u64)
        .map(|id| {
            make_node(
                id,
                Arc::clone(&budget),
                MemoryCap::BudgetOnly,
                None,
                NonZeroUsize::new(1),
            )
        })
        .collect();
    let cluster = CacheCluster::new(
        hosts.clone(),
        CacheClusterConfig {
            table_size: MAGLEV_COMPACT_TABLE_SIZE,
            bounded_load: BoundedLoadFactor::default(),
        },
    )
    .unwrap();
    assert_eq!(hosts.len(), 3);

    for (idx, kind) in [
        UpstreamFailureKind::Io,
        UpstreamFailureKind::Upstream,
        UpstreamFailureKind::MisplacedNodeUnavailable,
    ]
    .into_iter()
    .enumerate()
    {
        let key = make_key(0xA11C_E000 + u128::try_from(idx).unwrap(), 0, FOUR_KIB);
        let digest = oracle_digest(&oracle_payload(key));
        let fetcher = FailingUpstreamFetcher {
            calls: AtomicUsize::new(0),
            kind,
        };
        let err = cluster
            .read_block(key, digest, &fetcher, None, None)
            .unwrap_err();
        assert!(
            matches!(err, CacheError::Upstream { ref detail } if !detail.contains("cache disk I/O")),
            "case {idx}: expected typed CacheError::Upstream without disk mislabeling, got {err:?}"
        );
        assert_eq!(
            fetcher.calls.load(Ordering::SeqCst),
            1,
            "case {idx}: 3-host cluster must issue exact count = 1 upstream fetch (never hosts+1)"
        );
        assert_eq!(
            hosts.iter().filter(|h| h.is_alive()).count(),
            3,
            "case {idx}: upstream failure must leave all 3 cache hosts alive"
        );
    }
}

/// S15.2 / CLAUDE.md §3: Opening the optional NVMe disk tier uses `OpenOptions::create_new(true)`
/// so a pre-existing file is never silently truncated and two cache instances cannot clobber one
/// backing path.
#[test]
fn s15_2_disk_tier_create_new_refuses_existing_file_without_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let existing_path = dir.path().join("do_not_truncate.dat");
    let sentinel = b"important existing database bytes - must stay intact";
    std::fs::write(&existing_path, sentinel).unwrap();

    let (budget, _readings) = test_budget(64 << 20);
    let err = SieveCache::new(SieveCacheConfig {
        budget: Arc::clone(&budget),
        memory_cap: MemoryCap::BudgetOnly,
        disk: Some(DiskTierConfig {
            path: existing_path.clone(),
            capacity_bytes: NonZeroU64::new(1 << 20).unwrap(),
        }),
        shards: NonZeroUsize::new(1),
    })
    .err()
    .expect("opening disk tier over an existing file must be refused");
    assert!(
        matches!(
            err,
            CacheError::Io {
                kind: std::io::ErrorKind::AlreadyExists,
                ..
            }
        ),
        "expected AlreadyExists refusal, got {err:?}"
    );
    assert_eq!(
        std::fs::read(&existing_path).unwrap().as_slice(),
        sentinel,
        "pre-existing file must remain completely untouched"
    );

    let active_path = dir.path().join("exclusive_cache.bin");
    let one_entry = SieveCache::entry_footprint(FOUR_KIB).unwrap();
    let first = SieveCache::new(SieveCacheConfig {
        budget: Arc::clone(&budget),
        memory_cap: MemoryCap::Fixed(NonZeroU64::new(one_entry).unwrap()),
        disk: Some(DiskTierConfig {
            path: active_path.clone(),
            capacity_bytes: NonZeroU64::new(1 << 20).unwrap(),
        }),
        shards: NonZeroUsize::new(1),
    })
    .unwrap();
    let k1 = make_key(0x5500_0001, 0, FOUR_KIB);
    let k2 = make_key(0x5500_0002, 0, FOUR_KIB);
    let p1 = oracle_payload(k1);
    let p2 = oracle_payload(k2);
    let d1 = oracle_digest(&p1);
    let d2 = oracle_digest(&p2);
    first.insert(k1, CachedBlock::from_slice(&p1), d1).unwrap();
    first.insert(k2, CachedBlock::from_slice(&p2), d2).unwrap();
    assert!(first.disk_block_span(k1).unwrap().is_some());

    let second_err = SieveCache::new(SieveCacheConfig {
        budget: Arc::clone(&budget),
        memory_cap: MemoryCap::Fixed(NonZeroU64::new(one_entry).unwrap()),
        disk: Some(DiskTierConfig {
            path: active_path,
            capacity_bytes: NonZeroU64::new(1 << 20).unwrap(),
        }),
        shards: NonZeroUsize::new(1),
    })
    .err()
    .expect("second cache on active disk tier path must be refused");
    assert!(matches!(
        second_err,
        CacheError::Io {
            kind: std::io::ErrorKind::AlreadyExists,
            ..
        }
    ));

    let hit = first.get(k1, d1).unwrap().unwrap();
    assert_eq!(hit.tier, CacheTier::Disk);
    assert_eq!(hit.bytes.as_ref(), p1.as_slice());
}

/// S15.2.2 & S15.2.3: 1-node and 1-alive Maglev rings return `(only, only)` in O(1) without
/// scanning the 655,373-slot table, and `CacheBlockKey::for_manifest_shard` reports actual
/// out-of-range `offset` and `len` values.
#[test]
fn s15_2_2_s15_2_3_one_node_maglev_short_circuit_and_manifest_range_errors() {
    let key = make_key(0x0001_0001, 0, FOUR_KIB);

    let one = MaglevRing::new(&[NodeId(7)]).unwrap();
    assert_eq!(one.table_size(), MAGLEV_TABLE_SIZE);
    for i in 0..1_000u32 {
        let k = make_key(0x0001_0001, i * FOUR_KIB, FOUR_KIB);
        assert_eq!(one.route_pair(k), Some((NodeId(7), NodeId(7))));
        assert_eq!(one.route_live_pair(k), Some((NodeId(7), NodeId(7))));
    }
    assert!(one.mark_dead(NodeId(7)));
    assert_eq!(one.route_live_pair(key), None);
    assert!(one.mark_alive(NodeId(7)));
    assert_eq!(one.route_live_pair(key), Some((NodeId(7), NodeId(7))));

    let two = MaglevRing::new(&[NodeId(1), NodeId(2)]).unwrap();
    let (p1, p2) = two.route_pair(key).unwrap();
    assert_ne!(p1, p2);
    assert!(two.mark_dead(NodeId(2)));
    for i in 0..1_000u32 {
        let k = make_key(0x0002_0002, i * FOUR_KIB, FOUR_KIB);
        assert_eq!(two.route_live_pair(k), Some((NodeId(1), NodeId(1))));
    }
    assert!(two.mark_alive(NodeId(2)));
    let (lp1, lp2) = two.route_live_pair(key).unwrap();
    assert_ne!(lp1, lp2);

    // `for_manifest_shard` reports exact actual `offset` and `len` when exceeding u32 range.
    let seg = SegmentId(0xBEEF_0001u128.to_be_bytes());
    let oversized_len = u64::from(u32::MAX) + 7;
    let mut manifest = SegmentManifest {
        stripe: StripeId {
            segment: seg,
            generation: 1,
            attempt: [1u8; 16],
        },
        codec: CodecKind::Lrc4_2_1,
        payload_len: oversized_len * 4,
        shard_len: oversized_len,
        digests: vec![0u32; 7],
        shard_hashes: vec![[0u8; 32]; 7],
        placement: Placement::spread(
            CodecKind::Lrc4_2_1,
            &(1..=7).map(NodeId).collect::<Vec<_>>(),
        )
        .unwrap(),
        key: SealedKey {
            record: vec![0u8; 40],
            tag: [0u8; 16],
            commitment: [0u8; 32],
        },
    };
    assert_eq!(
        CacheBlockKey::for_manifest_shard(&manifest, 2),
        Err(CacheError::InvalidBlockRange {
            offset: oversized_len * 2,
            len: oversized_len,
        })
    );

    let one_gib = 1u64 << 30;
    manifest.shard_len = one_gib;
    assert_eq!(
        CacheBlockKey::for_manifest_shard(&manifest, 4),
        Err(CacheError::InvalidBlockRange {
            offset: one_gib * 4,
            len: one_gib,
        })
    );
}
