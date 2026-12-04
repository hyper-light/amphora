//! Behavioral tests for Phase 1 Item 1.2 (`docs/CONCURRENCY_DESIGN.md`):
//! lock-free hierarchical thread-local memory budget credit leases (`HierarchicalBudget` and
//! `CreditLease`). Covers S1.2.1, S1.2.2, S1.2.3, EWMA adaptation & contraction, concurrent
//! park/resume/reclaim conservation, `Source` integration, and boundary/overflow refusals.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::credit_lease::{CreditSlot, HierarchicalBudget};
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::LimboError;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Barrier;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

/// S1.2.1 (Strict ceiling under 64-thread pressure):
/// 4 MiB budget, 64 concurrent writers reserving 1 KiB chunks until refusal.
/// Expect: `global_used <= 4 MiB` at every instant, refused reserves change 0 bytes,
/// aggregate live bytes never exceed 4 MiB, and after all release `global_used == 0`.
#[test]
fn s1_2_1_strict_ceiling_under_64_thread_pressure() {
    let limit = 4 * MIB;
    let workers = 64usize;
    let chunk = KIB;
    let budget = HierarchicalBudget::new(limit, workers);

    let start = Barrier::new(workers);
    let hold_peak = Barrier::new(workers);
    let total_held = AtomicU64::new(0);
    let peak_observed_used = AtomicU64::new(0);
    let total_refusals = AtomicU64::new(0);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let mut lease = budget
                    .acquire_lease()
                    .expect("each of 64 workers gets a bounded slot");
                start.wait();

                let mut my_held = 0u64;
                loop {
                    let avail_before = lease.available();
                    match lease.reserve("s1.2.1 row", chunk) {
                        Ok(()) => {
                            my_held += chunk;
                            let live_after = total_held.fetch_add(chunk, Ordering::AcqRel) + chunk;
                            assert!(
                                live_after <= limit,
                                "independent live bytes overshot ceiling: {live_after} > {limit}"
                            );
                            let used_now = budget.global_used();
                            assert!(
                                used_now <= limit,
                                "global_used overshot ceiling: {used_now} > {limit}"
                            );
                            peak_observed_used.fetch_max(used_now, Ordering::AcqRel);
                        }
                        Err(LimboError::MemoryBudget(full)) => {
                            assert_eq!(full.what, "s1.2.1 row");
                            assert_eq!(full.asked, chunk);
                            assert_eq!(full.limit, limit);
                            assert!(full.held <= limit);
                            assert_eq!(
                                lease.available(),
                                avail_before,
                                "refused reserve must change 0 local bytes"
                            );
                            total_refusals.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        Err(other) => panic!("unexpected error on reserve: {other:?}"),
                    }
                }

                // Re-attempting while at ceiling must keep failing and change 0 bytes.
                let avail_before_retry = lease.available();
                let used_before_retry = budget.global_used();
                let retry = lease.reserve("s1.2.1 retry", chunk);
                assert!(
                    matches!(
                        retry,
                        Err(LimboError::MemoryBudget(ref full))
                            if full.what == "s1.2.1 retry"
                                && full.asked == chunk
                                && full.limit == limit
                    ),
                    "retry at ceiling must return MemoryBudget, got {retry:?}"
                );
                assert_eq!(lease.available(), avail_before_retry);
                assert!(used_before_retry <= limit);

                // Hold every worker's reserved bytes simultaneously to verify exact saturation.
                hold_peak.wait();

                let peak_live = total_held.load(Ordering::Acquire);
                assert!(
                    peak_live <= limit,
                    "simultaneous held sum exceeded limit: {peak_live} > {limit}"
                );
                assert!(
                    budget.global_used() <= limit,
                    "global_used at peak exceeded limit"
                );

                // Release everything back and drop the lease.
                total_held.fetch_sub(my_held, Ordering::AcqRel);
                lease.release(my_held);
            });
        }
    });

    assert!(
        total_refusals.load(Ordering::Acquire) >= workers as u64,
        "every worker must have hit MemoryBudget refusal (non-vacuity)"
    );
    assert_eq!(
        peak_observed_used.load(Ordering::Acquire),
        limit,
        "1 KiB chunks with zero cold EWMA should saturate exact 4 MiB ceiling"
    );
    assert_eq!(total_held.load(Ordering::Acquire), 0);
    assert_eq!(
        budget.global_used(),
        0,
        "all leases dropped after release must return global_used to 0"
    );
}

/// S1.2.2 (Idle-worker credit starvation prevention):
/// Worker A reserves and releases 3.5 MiB retaining local credit, then parks/idles;
/// Worker B requests 3.5 MiB on a 4 MiB budget.
/// Expect: Worker B succeeds via lock-free idle reclaim without false `MemoryBudget`, AND when
/// Worker A resumes (explicitly or implicitly via `reserve`) it refills without double-spending.
#[test]
fn s1_2_2_idle_worker_credit_starvation_prevention() {
    let limit = 4 * MIB;
    let big = 3 * MIB + 512 * KIB;
    let half_mib = 512 * KIB;
    let budget = HierarchicalBudget::new(limit, 4);

    let mut lease_a = budget.acquire_lease().expect("worker A slot");
    let mut lease_b = budget.acquire_lease().expect("worker B slot");

    // Worker A reserves 3.5 MiB, records its working set, and releases it while retaining local credit.
    lease_a.reserve("worker_a_init", big).unwrap();
    lease_a.record_txn_footprint(big);
    lease_a.release(big);
    assert_eq!(
        lease_a.available(),
        big,
        "Worker A must retain 3.5 MiB local credit within 4x EWMA band"
    );
    assert_eq!(budget.global_used(), big);

    // Worker A parks/idles, exposing its 3.5 MiB cached credit for lock-free peer reclamation.
    lease_a.park();
    assert!(lease_a.is_parked());
    assert_eq!(budget.total_idle_available(), big);
    assert_eq!(budget.global_used(), big);

    // Worker B asks for 3.5 MiB while only 0.5 MiB global headroom exists.
    // Must succeed via lock-free idle reclaim from Worker A without false MemoryBudget.
    lease_b
        .reserve("worker_b_big", big)
        .expect("Worker B must reclaim Worker A's idle credit instead of false MemoryBudget");
    assert!(
        lease_b.reclaimed_bytes() >= 3 * MIB,
        "Worker B must have reclaimed at least 3 MiB from Worker A (got {})",
        lease_b.reclaimed_bytes()
    );
    assert!(budget.global_used() <= limit);
    assert!(lease_a.slot_reclaim_epoch() >= 1);
    assert!(budget.reclaim_epoch() >= 1);

    // Worker A resumes: reclaimed credit must be gone, so it cannot double-spend.
    let kept = lease_a.resume();
    assert!(!lease_a.is_parked());
    assert_eq!(kept, 0, "Worker B reclaimed Worker A's entire 3.5 MiB");
    assert_eq!(lease_a.available(), 0);

    // Worker A attempts 1 MiB while Worker B holds 3.5 MiB -> must be refused (no double-spend!).
    let over = lease_a.reserve("worker_a_over", MIB);
    assert!(
        matches!(
            over,
            Err(LimboError::MemoryBudget(ref full))
                if full.what == "worker_a_over"
                    && full.asked == MIB
                    && full.limit == limit
        ),
        "resumed Worker A must not double-spend reclaimed credit, got {over:?}"
    );

    // Worker A can still reserve the remaining 0.5 MiB headroom exactly up to the 4 MiB ceiling.
    lease_a.reserve("worker_a_fit", half_mib).unwrap();
    assert_eq!(budget.global_used(), limit);
    assert!(matches!(
        lease_a.reserve("worker_a_one_more", 1),
        Err(LimboError::MemoryBudget(_))
    ));

    // Release and test implicit wake (calling `reserve` directly on a parked lease after reclaim).
    lease_b.release(big);
    lease_b.park();
    lease_a.release(half_mib);
    lease_a.park();
    assert_eq!(budget.total_idle_available(), limit);

    let mut lease_c = budget.acquire_lease().expect("worker C slot");
    lease_c
        .reserve("worker_c_all", limit)
        .expect("Worker C must reclaim combined 4 MiB from parked A and B");
    assert_eq!(budget.global_used(), limit);

    // Worker B calls `reserve` directly without calling `resume()` first -> must auto-resume
    // safely and refuse (never double-spending the 3.5 MiB it had parked).
    assert!(lease_b.is_parked());
    let direct_refused = lease_b.reserve("worker_b_direct_after_steal", 1);
    assert!(
        matches!(direct_refused, Err(LimboError::MemoryBudget(_))),
        "direct reserve after idle reclaim must refuse without double-spending, got {direct_refused:?}"
    );
    assert!(!lease_b.is_parked());

    // Release and drop all leases -> global_used returns to 0 exactly.
    lease_c.release(limit);
    drop(lease_a);
    drop(lease_b);
    drop(lease_c);
    assert_eq!(budget.global_used(), 0);
}

/// Concurrent S1.2.2 stress: 16 threads rapidly reserve, release, park, resume, and reclaim
/// against a tight 2 MiB budget, verifying an independent atomic live-bytes oracle NEVER
/// exceeds the budget ceiling (proving zero double-spend under arbitrary thread interleavings).
#[test]
fn s1_2_2_concurrent_park_resume_reclaim_never_double_spends() {
    let limit = 2 * MIB;
    let workers = 16usize;
    let budget = HierarchicalBudget::new(limit, workers);
    let start = Barrier::new(workers);
    let live_in_use = AtomicU64::new(0);
    let peak_live = AtomicU64::new(0);
    let total_reclaimed = AtomicU64::new(0);
    let total_refusals = AtomicU64::new(0);

    std::thread::scope(|scope| {
        for tid in 0..workers {
            let budget = &budget;
            let start = &start;
            let live_in_use = &live_in_use;
            let peak_live = &peak_live;
            let total_reclaimed = &total_reclaimed;
            let total_refusals = &total_refusals;
            scope.spawn(move || {
                let mut rng = ChaCha8Rng::seed_from_u64(0xC0ED_1202_0000 + tid as u64);
                let mut lease = budget.acquire_lease().expect("slot");
                start.wait();

                for step in 0..400u32 {
                    // Request between 64 KiB and 512 KiB to force heavy cross-worker reclamation.
                    let ask = (rng.random_range(1u64..=8)) * 64 * KIB;
                    match lease.reserve("concurrent_reclaim", ask) {
                        Ok(()) => {
                            let live = live_in_use.fetch_add(ask, Ordering::AcqRel) + ask;
                            assert!(
                                live <= limit,
                                "DOUBLE-SPEND DETECTED: live_in_use={live} > limit={limit}"
                            );
                            peak_live.fetch_max(live, Ordering::AcqRel);
                            assert!(budget.global_used() <= limit, "global_used exceeded limit");
                            lease.record_txn_footprint(ask);

                            // Release before decrement? No: decrement oracle first so another
                            // thread reclaiming immediately sees accurate live bound, then release.
                            live_in_use.fetch_sub(ask, Ordering::AcqRel);
                            lease.release(ask);
                        }
                        Err(LimboError::MemoryBudget(full)) => {
                            assert_eq!(full.limit, limit);
                            assert!(full.held <= limit);
                            total_refusals.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(other) => panic!("unexpected error: {other:?}"),
                    }

                    if step % 2 == 0 {
                        lease.park();
                        if step % 4 == 0 {
                            std::thread::yield_now();
                            let _ = lease.resume();
                        }
                        // Else leave parked so next iteration exercises direct auto-resume.
                    }
                }

                // Deterministic barrier-coordinated reclaim round (independent of scheduler luck):
                // reset all leases so global_used == 0, even workers (8) retain & park 256 KiB
                // each (filling the entire 2 MiB budget as idle credit), then odd workers (8)
                // each reserve 256 KiB via lock-free peer reclamation with 0 global headroom.
                total_reclaimed.fetch_add(lease.reclaimed_bytes(), Ordering::Relaxed);
                drop(lease);
                start.wait();
                let mut lease = budget.acquire_lease().expect("slot");
                if tid % 2 == 0 {
                    lease.reserve("coord_park", 256 * KIB).unwrap();
                    lease.record_txn_footprint(256 * KIB);
                    lease.release(256 * KIB);
                    lease.park();
                }
                start.wait();
                if tid % 2 == 1 {
                    lease
                        .reserve("coord_reclaim", 256 * KIB)
                        .expect("odd worker must reclaim 256 KiB from parked even workers");
                    let live = live_in_use.fetch_add(256 * KIB, Ordering::AcqRel) + 256 * KIB;
                    assert!(live <= limit);
                }
                start.wait();
                if tid % 2 == 0 {
                    assert_eq!(lease.resume(), 0, "all 2 MiB was reclaimed by odd workers");
                    assert!(matches!(
                        lease.reserve("coord_no_double_spend", 1),
                        Err(LimboError::MemoryBudget(_))
                    ));
                }
                start.wait();
                if tid % 2 == 1 {
                    live_in_use.fetch_sub(256 * KIB, Ordering::AcqRel);
                    lease.release(256 * KIB);
                }

                total_reclaimed.fetch_add(lease.reclaimed_bytes(), Ordering::Relaxed);
            });
        }
    });

    assert!(
        peak_live.load(Ordering::Acquire) > 0,
        "workload must have reserved live bytes"
    );
    assert!(
        total_reclaimed.load(Ordering::Acquire) > 0,
        "concurrent tight-budget park/resume must trigger idle credit reclamation (non-vacuity)"
    );
    assert!(
        total_refusals.load(Ordering::Acquire) > 0 || budget.reclaim_epoch() > 0,
        "tight 2 MiB budget across 16 workers requesting up to 512 KiB must exercise pressure"
    );
    assert_eq!(live_in_use.load(Ordering::Acquire), 0);
    assert_eq!(budget.global_used(), 0);
}

/// S1.2.3 (Zero-leak stress soak & steady-state global CAS rate < 0.01):
/// Part 1: 32 concurrent threads running steady-state transactions (commits, aborts, savepoint
/// truncations) verify steady-state global CAS rate `< 0.01` per reserve and `global_used == 0`.
/// Part 2: 32 concurrent threads under tight 4 MiB pressure mixing EWMA regime shifts, commits,
/// aborts, savepoint truncations, park/resume, lease drop/reacquire, and budget refusals verify
/// `live_in_use <= limit`, `global_used <= limit`, and exact `global_used == 0` at end.
#[test]
fn s1_2_3_zero_leak_stress_soak_and_cas_rate() {
    // Part 1: Steady-state CAS rate < 0.01 across 32 threads.
    {
        let workers = 32usize;
        let limit = 64 * MIB;
        let budget = HierarchicalBudget::new(limit, workers);
        let start = Barrier::new(workers);
        let steady_reserves = AtomicU64::new(0);
        let steady_cas = AtomicU64::new(0);
        let steady_atomics = AtomicU64::new(0);

        std::thread::scope(|scope| {
            for tid in 0..workers {
                let budget = &budget;
                let start = &start;
                let steady_reserves = &steady_reserves;
                let steady_cas = &steady_cas;
                let steady_atomics = &steady_atomics;
                scope.spawn(move || {
                    let mut lease = budget.acquire_lease().expect("slot");
                    start.wait();

                    // Warmup: learn 64 KiB transaction working set (128 x 512 B chunks).
                    for _ in 0..8 {
                        let mut held = 0u64;
                        for _ in 0..128 {
                            lease.reserve("warmup", 512).unwrap();
                            held += 512;
                        }
                        lease.record_txn_footprint(held);
                        lease.release(held);
                    }

                    let cas_before = lease.global_cas_ops();
                    let atomics_before = lease.total_global_atomic_ops();
                    let mut local_reserves = 0u64;

                    for txn in 0..150u32 {
                        let mut txn_held = 0u64;
                        // Phase 1: 64 reserves before savepoint.
                        for _ in 0..64 {
                            lease.reserve("steady_pre_sp", 512).unwrap();
                            txn_held += 512;
                            local_reserves += 1;
                        }
                        let savepoint_held = txn_held;
                        // Phase 2: 64 reserves after savepoint.
                        for _ in 0..64 {
                            lease.reserve("steady_post_sp", 512).unwrap();
                            txn_held += 512;
                            local_reserves += 1;
                        }
                        // Savepoint truncation on every 3rd txn.
                        if (txn + tid as u32).is_multiple_of(3) {
                            let truncated = txn_held - savepoint_held;
                            lease.release(truncated);
                            txn_held = savepoint_held;
                            // Re-insert 64 rows after savepoint rollback.
                            for _ in 0..64 {
                                lease.reserve("steady_retry_sp", 512).unwrap();
                                txn_held += 512;
                                local_reserves += 1;
                            }
                        }
                        lease.record_txn_footprint(txn_held);
                        // Commit or abort both release txn's write-set memory back to the lease.
                        lease.release(txn_held);
                    }

                    steady_reserves.fetch_add(local_reserves, Ordering::Relaxed);
                    steady_cas.fetch_add(lease.global_cas_ops() - cas_before, Ordering::Relaxed);
                    steady_atomics.fetch_add(
                        lease.total_global_atomic_ops() - atomics_before,
                        Ordering::Relaxed,
                    );
                });
            }
        });

        let total_res = steady_reserves.load(Ordering::Acquire);
        let total_cas = steady_cas.load(Ordering::Acquire);
        let total_atomics = steady_atomics.load(Ordering::Acquire);
        assert!(
            total_res >= 600_000,
            "non-vacuity: got {total_res} reserves"
        );
        let cas_rate = total_cas as f64 / total_res as f64;
        let atomic_rate = total_atomics as f64 / total_res as f64;
        assert!(
            cas_rate < 0.01,
            "steady-state global CAS rate must be < 0.01 per reserve, got {cas_rate:.6} ({total_cas}/{total_res})"
        );
        assert!(
            atomic_rate < 0.01,
            "steady-state total global atomic rate must be < 0.01 per reserve, got {atomic_rate:.6} ({total_atomics}/{total_res})"
        );
        assert_eq!(budget.global_used(), 0);
    }

    // Part 2: Tight-budget stress soak across 32 threads with commits, aborts, savepoint
    // truncations, EWMA regime shifts, park/resume, lease drop/reacquire, and refusals.
    // Aggregate staggered demand (~3.75 MiB) strictly exceeds the 2 MiB ceiling so refusals,
    // contractions, and zero-leak cleanup are all guaranteed non-vacuously.
    {
        let workers = 32usize;
        let limit = 2 * MIB;
        let budget = HierarchicalBudget::new(limit, workers);
        let start = Barrier::new(workers);
        let live_in_use = AtomicU64::new(0);
        let commits = AtomicU64::new(0);
        let aborts = AtomicU64::new(0);
        let savepoints = AtomicU64::new(0);
        let refusals = AtomicU64::new(0);
        let returns = AtomicU64::new(0);
        let reclaims = AtomicU64::new(0);

        std::thread::scope(|scope| {
            for tid in 0..workers {
                let budget = &budget;
                let start = &start;
                let live_in_use = &live_in_use;
                let commits = &commits;
                let aborts = &aborts;
                let savepoints = &savepoints;
                let refusals = &refusals;
                let returns = &returns;
                let reclaims = &reclaims;
                scope.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(0x50A4_1203_0000 + tid as u64);
                    let mut lease = budget.acquire_lease().expect("slot");
                    start.wait();

                    for txn in 0..250u32 {
                        // Periodically drop and re-acquire lease to stress slot recycling & Drop.
                        if txn > 0 && txn % 80 == 0 {
                            returns.fetch_add(lease.global_return_ops(), Ordering::Relaxed);
                            reclaims.fetch_add(lease.reclaimed_bytes(), Ordering::Relaxed);
                            drop(lease);
                            lease = loop {
                                match budget.acquire_lease() {
                                    Ok(l) => break l,
                                    Err(LimboError::Busy) => std::thread::yield_now(),
                                    Err(other) => panic!("unexpected acquire error: {other:?}"),
                                }
                            };
                        }

                        // Alternate between small (4 KiB), medium (64 KiB), and large spike (384 KiB)
                        // regimes so EWMA adapts upward and contracts downward.
                        let (chunks, chunk_size) = match (txn / 25 + tid as u32) % 4 {
                            0 => (8u32, 512u64),
                            1 => (32u32, 2 * KIB),
                            2 => (48u32, 8 * KIB),
                            _ => (16u32, KIB),
                        };

                        let mut held = 0u64;
                        let mut savepoint_at: Option<u64> = None;
                        let mut failed = false;

                        for step in 0..chunks {
                            if step == chunks / 2 {
                                savepoint_at = Some(held);
                            }
                            match lease.reserve("soak_row", chunk_size) {
                                Ok(()) => {
                                    held += chunk_size;
                                    let live = live_in_use.fetch_add(chunk_size, Ordering::AcqRel)
                                        + chunk_size;
                                    assert!(
                                        live <= limit,
                                        "live bytes exceeded ceiling: {live} > {limit}"
                                    );
                                    assert!(budget.global_used() <= limit);
                                }
                                Err(LimboError::MemoryBudget(full)) => {
                                    assert_eq!(full.what, "soak_row");
                                    assert_eq!(full.asked, chunk_size);
                                    assert_eq!(full.limit, limit);
                                    refusals.fetch_add(1, Ordering::Relaxed);
                                    failed = true;
                                    break;
                                }
                                Err(other) => panic!("unexpected error: {other:?}"),
                            }

                            // Randomly roll back to savepoint on ~25% of txns.
                            if step + 1 == chunks && rng.random_ratio(1, 4) {
                                if let Some(sp) = savepoint_at {
                                    let truncate = held - sp;
                                    if truncate > 0 {
                                        live_in_use.fetch_sub(truncate, Ordering::AcqRel);
                                        lease.release(truncate);
                                        held = sp;
                                        savepoints.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }

                        if held > 0 {
                            if !failed {
                                lease.record_txn_footprint(held);
                            }
                            live_in_use.fetch_sub(held, Ordering::AcqRel);
                            lease.release(held);
                        }

                        if failed || rng.random_ratio(1, 5) {
                            aborts.fetch_add(1, Ordering::Relaxed);
                        } else {
                            commits.fetch_add(1, Ordering::Relaxed);
                        }

                        if rng.random_ratio(1, 4) {
                            lease.park();
                        }
                    }

                    returns.fetch_add(lease.global_return_ops(), Ordering::Relaxed);
                    reclaims.fetch_add(lease.reclaimed_bytes(), Ordering::Relaxed);
                });
            }
        });

        // After chaotic soak completes and all 32 leases drop, zero bytes may remain accounted.
        assert_eq!(live_in_use.load(Ordering::Acquire), 0);
        assert_eq!(budget.global_used(), 0);

        // Deterministic 16-on-16 idle-reclaim wave under zero global headroom (independent of
        // OS scheduler timing): 16 workers retain & park 128 KiB each (exact 2 MiB), then 16
        // peer workers concurrently reclaim all 2 MiB lock-free.
        let wave_barrier = Barrier::new(workers);
        std::thread::scope(|scope| {
            for tid in 0..workers {
                let budget = &budget;
                let wave_barrier = &wave_barrier;
                let live_in_use = &live_in_use;
                let reclaims = &reclaims;
                scope.spawn(move || {
                    let mut lease = budget.acquire_lease().expect("slot");
                    let chunk = 128 * KIB;
                    if tid < workers / 2 {
                        lease.reserve("soak_park", chunk).unwrap();
                        lease.record_txn_footprint(chunk);
                        lease.release(chunk);
                        lease.park();
                    }
                    wave_barrier.wait();
                    if tid >= workers / 2 {
                        lease
                            .reserve("soak_reclaim", chunk)
                            .expect("second half must reclaim 2 MiB parked by first half");
                        let live = live_in_use.fetch_add(chunk, Ordering::AcqRel) + chunk;
                        assert!(live <= limit);
                    }
                    wave_barrier.wait();
                    if tid < workers / 2 {
                        assert_eq!(lease.resume(), 0);
                    }
                    wave_barrier.wait();
                    if tid >= workers / 2 {
                        live_in_use.fetch_sub(chunk, Ordering::AcqRel);
                        lease.release(chunk);
                    }
                    reclaims.fetch_add(lease.reclaimed_bytes(), Ordering::Relaxed);
                });
            }
        });

        assert!(commits.load(Ordering::Acquire) > 0);
        assert!(aborts.load(Ordering::Acquire) > 0);
        assert!(savepoints.load(Ordering::Acquire) > 0);
        assert!(refusals.load(Ordering::Acquire) > 0);
        assert!(returns.load(Ordering::Acquire) > 0);
        assert!(reclaims.load(Ordering::Acquire) > 0);
        assert_eq!(live_in_use.load(Ordering::Acquire), 0);
        assert_eq!(
            budget.global_used(),
            0,
            "zero-leak invariant: global_used must equal 0 exactly after soak"
        );
    }
}

/// Verifies EWMA adapts cleanly with zero hardcoded initial quantum, leases `2 * ewma`,
/// retains credit within `<= 4 * ewma` (zero global atomics), and contracts back to `2 * ewma`
/// both on `release()` above `4 * ewma` and when EWMA shrinks.
#[test]
fn ewma_adapts_quantum_and_contracts_on_workload_shrink() {
    let budget = HierarchicalBudget::new(16 * MIB, 2);
    let mut lease = budget.acquire_lease().expect("slot");

    // Cold start: ewma == 0 -> exact-fit refill, no magic initial quantum.
    assert_eq!(lease.ewma_txn_bytes(), 0);
    lease.reserve("cold", KIB).unwrap();
    assert_eq!(lease.available(), 0);
    assert_eq!(budget.global_used(), KIB);
    lease.release(KIB);
    assert_eq!(lease.available(), KIB);

    // First non-zero footprint seeds EWMA directly (no cold lag).
    lease.record_txn_footprint(64 * KIB);
    assert_eq!(lease.ewma_txn_bytes(), 64 * KIB);

    // Next miss leases 2 * ewma = 128 KiB (since available = 1 KiB, deficit = 1 KiB, target = 128 KiB).
    lease.reserve("warm_refill", 2 * KIB).unwrap();
    assert_eq!(
        lease.available(),
        127 * KIB,
        "grant of 128 KiB minus 1 KiB deficit leaves 127 KiB available"
    );
    assert_eq!(budget.global_used(), 129 * KIB);

    // Subsequent reserves within 127 KiB perform 0 global CAS ops!
    let cas_before = lease.global_cas_ops();
    for _ in 0..127 {
        lease.reserve("fast_path", KIB).unwrap();
    }
    assert_eq!(
        lease.global_cas_ops(),
        cas_before,
        "fast path must execute 0 global CAS ops"
    );
    assert_eq!(lease.available(), 0);

    // Release 129 KiB (<= 4 * 64 KiB = 256 KiB): 0 global returns!
    let returns_before = lease.global_return_ops();
    lease.release(129 * KIB);
    assert_eq!(lease.global_return_ops(), returns_before);
    assert_eq!(lease.available(), 129 * KIB);

    // Reserve and release an extra 200 KiB so total available would reach 329 KiB > 4 * 64 KiB (256 KiB).
    lease.reserve("spike", 200 * KIB).unwrap();
    lease.release(200 * KIB);
    // Available after release must contract to exactly 2 * ewma = 128 KiB.
    assert_eq!(lease.available(), 128 * KIB);
    assert_eq!(budget.global_used(), 128 * KIB);
    assert!(lease.global_return_ops() > returns_before);

    // Shrink workload to 1 KiB txns: EWMA (α = 1/8 with ceiling step) converges from 65536 to
    // 1024 in 72 samples and contracts excess cached credit back to global_used.
    let mut prev_ewma = lease.ewma_txn_bytes();
    for _ in 0..80 {
        lease.record_txn_footprint(KIB);
        assert!(lease.ewma_txn_bytes() <= prev_ewma);
        prev_ewma = lease.ewma_txn_bytes();
    }
    assert_eq!(
        lease.ewma_txn_bytes(),
        KIB,
        "directed EWMA must converge to 1 KiB without integer-truncation stall"
    );
    // Further 1 KiB observations stay stable at exact 1 KiB.
    lease.record_txn_footprint(KIB);
    assert_eq!(lease.ewma_txn_bytes(), KIB);
    assert!(
        lease.available() <= 4 * KIB,
        "shrinking EWMA must contract excess cached credit, got {}",
        lease.available()
    );
    assert_eq!(budget.global_used(), lease.available());

    drop(lease);
    assert_eq!(budget.global_used(), 0);
}

/// Boundary, overflow, deficit accounting, slot exhaustion, cache-line alignment, cross-thread
/// release, and `memory::Source` integration checks.
#[test]
fn edge_cases_bounds_overflow_slot_exhaustion_and_source_integration() {
    // 1. Cache-line alignment: 128-byte aligned to isolate both 64B x86_64 spatial prefetch pairs
    //    and 128B Apple Silicon lines.
    assert!(std::mem::align_of::<CreditSlot>() >= 128);
    assert_eq!(std::mem::size_of::<CreditSlot>() % 128, 0);

    // 2. Zero-byte budget: 0-byte reserve succeeds, 1-byte reserve fails typed.
    let zero_budget = HierarchicalBudget::new(0, 1);
    let mut z = zero_budget.acquire_lease().expect("slot");
    z.reserve("zero", 0).unwrap();
    assert!(matches!(
        z.reserve("one", 1),
        Err(LimboError::MemoryBudget(ref full))
            if full.what == "one" && full.asked == 1 && full.held == 0 && full.limit == 0
    ));
    drop(z);

    // 3. Partial local available + global headroom summing to exact request must NOT falsely refuse.
    let exact_budget = HierarchicalBudget::new(2048, 2);
    let mut e = exact_budget.acquire_lease().expect("slot");
    e.reserve("seed", 1024).unwrap();
    e.release(1024);
    assert_eq!(e.available(), 1024);
    assert_eq!(exact_budget.global_used(), 1024);
    // Needs 2048 total: 1024 local + 1024 global headroom == 2048 exact!
    e.reserve("exact_fit", 2048)
        .expect("available (1024) + headroom (1024) == 2048 must succeed");
    assert_eq!(e.available(), 0);
    assert_eq!(exact_budget.global_used(), 2048);
    // Asking for > global_limit must refuse immediately without disturbing local available.
    e.release(2048);
    assert_eq!(e.available(), 2048);
    assert!(matches!(
        e.reserve("too_big", 2049),
        Err(LimboError::MemoryBudget(ref full))
            if full.what == "too_big" && full.asked == 2049 && full.limit == 2048
    ));
    assert_eq!(e.available(), 2048);
    drop(e);
    assert_eq!(exact_budget.global_used(), 0);

    // 4. u64::MAX ceiling overflow safety.
    let max_budget = HierarchicalBudget::new(u64::MAX, 1);
    let mut m = max_budget.acquire_lease().expect("slot");
    m.reserve("small", 100).unwrap();
    assert!(matches!(
        m.reserve("overflow_ask", u64::MAX),
        Err(LimboError::MemoryBudget(ref full))
            if full.what == "overflow_ask" && full.asked == u64::MAX && full.limit == u64::MAX
    ));
    m.release(100);
    drop(m);
    assert_eq!(max_budget.global_used(), 0);

    // 5. Slot exhaustion and reuse.
    let zero_slots = HierarchicalBudget::new(4096, 0);
    assert!(matches!(zero_slots.acquire_lease(), Err(LimboError::Busy)));

    let two_slots = HierarchicalBudget::new(4096, 2);
    let l1 = two_slots.acquire_lease().expect("slot 1");
    let l2 = two_slots.acquire_lease().expect("slot 2");
    assert_ne!(l1.slot_index(), l2.slot_index());
    assert!(matches!(two_slots.acquire_lease(), Err(LimboError::Busy)));
    let freed_idx = l1.slot_index();
    drop(l1);
    let l3 = two_slots.acquire_lease().expect("reused slot");
    assert_eq!(l3.slot_index(), freed_idx);
    drop(l2);
    drop(l3);

    // 6. Cross-thread / cross-lease release preserves exact conservation.
    let xfer = HierarchicalBudget::new(4 * MIB, 2);
    let mut a = xfer.acquire_lease().expect("a");
    let mut b = xfer.acquire_lease().expect("b");
    a.reserve("xfer", MIB).unwrap();
    b.release(MIB);
    drop(a);
    drop(b);
    assert_eq!(xfer.global_used(), 0);

    // 7. `memory::Source` integration + lock-free idle reclaim on `Source::take`.
    let src_budget = HierarchicalBudget::new(4 * MIB, 2);
    assert!(src_budget.reclaims_on_refusal());
    assert_eq!(src_budget.room().unwrap(), 4 * MIB);

    let mut worker = src_budget.acquire_lease().expect("worker");
    worker.reserve("parked", 3 * MIB + 512 * KIB).unwrap();
    worker.release(3 * MIB + 512 * KIB);
    worker.park();
    assert_eq!(src_budget.room().unwrap(), 512 * KIB);

    // External `Source::take` (e.g. buffer pool) reclaims worker's parked credit seamlessly.
    src_budget
        .take("pool frames", 3 * MIB + 512 * KIB)
        .expect("Source::take must reclaim idle worker credit before refusing");
    assert_eq!(src_budget.room().unwrap(), 512 * KIB);
    assert_eq!(worker.resume(), 0);

    src_budget.give(3 * MIB + 512 * KIB);
    // Extra give must saturate at 0, never wrap underflow.
    src_budget.give(999);
    assert_eq!(src_budget.global_used(), 0);
    assert_eq!(src_budget.room().unwrap(), 4 * MIB);
    drop(worker);
}

/// Partial idle reclaim followed by terminal `MemoryBudget` refusal must refund all stolen idle
/// bytes to `global_used` (zero leak, accurate `BudgetFull.held`), and idle lifecycle methods
/// (`park`, `resume`, `release` while idle, `drop` while idle, `reclaim_idle_credits`) stay exact.
#[test]
fn partial_reclaim_refusal_refunds_stolen_bytes_and_idle_lifecycle_is_idempotent() {
    let limit = 4 * MIB;
    let budget = HierarchicalBudget::new(limit, 4);

    let mut worker_a = budget.acquire_lease().expect("A");
    let mut worker_b = budget.acquire_lease().expect("B");
    let mut worker_c = budget.acquire_lease().expect("C");

    // Worker C holds 3 MiB active in-use; Worker A parks 1 MiB idle -> global_used == 4 MiB.
    worker_c.reserve("c_active", 3 * MIB).unwrap();
    worker_a.reserve("a_seed", MIB).unwrap();
    worker_a.release(MIB);
    worker_a.park();
    // Idempotent second park() must not double-count idle_available.
    worker_a.park();
    assert_eq!(worker_a.available(), MIB);
    assert_eq!(budget.total_idle_available(), MIB);
    assert_eq!(budget.global_used(), limit);

    // Worker B asks for 2 MiB: can reclaim 1 MiB from A, still short of 2 MiB -> terminal refusal.
    // The 1 MiB reclaimed from A must be refunded to global_used (not leaked!), so held == 3 MiB.
    let refused = worker_b.reserve("b_unsatisfiable", 2 * MIB);
    assert!(
        matches!(
            refused,
            Err(LimboError::MemoryBudget(ref full))
                if full.what == "b_unsatisfiable"
                    && full.asked == 2 * MIB
                    && full.held == 3 * MIB
                    && full.limit == limit
        ),
        "partial reclaim refusal must refund stolen idle bytes and report exact live held, got {refused:?}"
    );
    assert_eq!(worker_b.available(), 0);
    assert_eq!(budget.global_used(), 3 * MIB);
    assert_eq!(worker_a.resume(), 0);
    // Idempotent second resume() returns current available balance cleanly.
    assert_eq!(worker_a.resume(), 0);

    // Release while parked returns bytes directly to global_used; drop while parked returns slot credit.
    worker_b.reserve("b_half", 512 * KIB).unwrap();
    worker_b.reserve("b_other", 512 * KIB).unwrap();
    worker_b.release(512 * KIB);
    worker_b.park();
    assert_eq!(worker_b.available(), 512 * KIB);
    assert_eq!(budget.global_used(), limit);
    // Releasing the other 512 KiB while parked immediately returns it to global_used.
    worker_b.release(512 * KIB);
    assert_eq!(budget.global_used(), 3 * MIB + 512 * KIB);
    assert_eq!(worker_b.available(), 512 * KIB);

    // Explicit `reclaim_idle_credits()` sweeps remaining parked credit to global_used.
    let swept = budget.reclaim_idle_credits();
    assert_eq!(swept, 512 * KIB);
    assert_eq!(budget.global_used(), 3 * MIB);
    assert_eq!(budget.total_idle_available(), 0);

    // Park credit and drop lease while parked -> Drop must return 100% of parked credit.
    worker_a.reserve("a_parked_drop", MIB).unwrap();
    worker_a.release(MIB);
    worker_a.park();
    assert_eq!(budget.global_used(), limit);
    drop(worker_a);
    assert_eq!(budget.global_used(), 3 * MIB);

    worker_c.release(3 * MIB);
    drop(worker_b);
    drop(worker_c);
    assert_eq!(budget.global_used(), 0);
}

/// Under global headroom pressure (`headroom < deficit`), idle reclamation must degrade smoothly
/// to exact deficit (`deficit`) rather than speculatively stripping parked peers for `2 * ewma`
/// and starving concurrent peer workers.
#[test]
fn idle_reclaim_under_pressure_takes_exact_fit_without_starving_peers() {
    let limit = 4 * MIB;
    let budget = HierarchicalBudget::new(limit, 4);

    let mut worker_a = budget.acquire_lease().expect("A");
    let mut worker_b = budget.acquire_lease().expect("B");
    let mut worker_c = budget.acquire_lease().expect("C");
    let mut worker_d = budget.acquire_lease().expect("D");

    // Seed Worker C with a large learned working set (ewma = 2 MiB -> 2*ewma = 4 MiB), then park
    // and let Worker A & B occupy the entire 4 MiB budget as parked idle credit (2 MiB each).
    worker_c.record_txn_footprint(2 * MIB);
    assert_eq!(worker_c.available(), 0);

    worker_a.reserve("a_park", 2 * MIB).unwrap();
    worker_a.release(2 * MIB);
    worker_a.park();

    worker_b.reserve("b_park", 2 * MIB).unwrap();
    worker_b.release(2 * MIB);
    worker_b.park();
    assert_eq!(budget.global_used(), limit);
    assert_eq!(budget.total_idle_available(), limit);

    // Worker C asks for 1 MiB under zero global headroom: must steal exact-fit 1 MiB, NOT 4 MiB.
    worker_c.reserve("c_exact_fit", MIB).unwrap();
    assert_eq!(
        worker_c.available(),
        0,
        "pressure reclaim must degrade to exact-fit instead of hoarding peer idle credit"
    );
    assert_eq!(budget.total_idle_available(), 3 * MIB);

    // Worker D now asks for 2 MiB: must succeed from the remaining 3 MiB parked across A & B.
    worker_d
        .reserve("d_peer_must_not_starve", 2 * MIB)
        .expect("exact-fit pressure reclaim must leave remaining 3 MiB for peer Worker D");
    assert_eq!(budget.total_idle_available(), MIB);

    // Remaining 1 MiB stays untouched for A/B when they resume.
    let kept_total = worker_a.resume() + worker_b.resume();
    assert_eq!(kept_total, MIB);

    worker_c.release(MIB);
    worker_d.release(2 * MIB);
    drop(worker_a);
    drop(worker_b);
    drop(worker_c);
    drop(worker_d);
    assert_eq!(budget.global_used(), 0);
}

/// P3 regression: concurrent `HierarchicalBudget::return_global` zero-drain Dekker handshake with
/// an upstream `Capped` `Source` MUST NEVER strand pooled credit after all workers drop to zero.
#[test]
fn p3_return_global_dekker_zero_drain_never_strands_upstream_credit() {
    use amphora_engine::storage::versioned::memory::Capped;
    use std::sync::Arc;

    let workers = 8usize;
    let limit = 4 * MIB;
    let upstream = Arc::new(Capped::new(limit));
    let budget = Arc::new(HierarchicalBudget::with_source(upstream.clone(), workers));

    for round in 0u64..128 {
        let start = Barrier::new(workers);
        let release_sync = Barrier::new(workers);
        std::thread::scope(|scope| {
            for tid in 0..workers {
                let b = budget.clone();
                let start_ref = &start;
                let rel_ref = &release_sync;
                scope.spawn(move || {
                    let mut lease = b.acquire_lease().expect("acquire slot");
                    start_ref.wait();
                    let bytes = ((tid as u64) + 1 + (round % 4)) * 4 * KIB;
                    lease.reserve("dekker_probe", bytes).expect("reserve");
                    lease.release(bytes);
                    rel_ref.wait();
                    // Concurrent drop calls `return_global` simultaneously across all 8 workers;
                    // the Dekker SeqCst handshake must drain 100% of `pooled_idle` back upstream.
                    drop(lease);
                });
            }
        });
        assert_eq!(
            budget.global_used(),
            0,
            "round {round}: global_used must be 0 after all leases drop"
        );
        assert_eq!(
            upstream.held(),
            0,
            "round {round}: Dekker zero-drain must return 100% of pooled_idle bytes to upstream Source"
        );
    }
}
