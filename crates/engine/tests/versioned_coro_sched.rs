//! `docs/CONCURRENCY_DESIGN_PT2.md` Phase 6 Item 6.1 (DAG `P2-6.1`): the cooperative stackless
//! coroutine scheduler (`storage::versioned::coro_sched`) and its prefetch seam, under the item's
//! scenarios S6.1.1-S6.1.4 and the `l2_bytes == None` fallback. Time is the tests' own: a tick is
//! one sweep, and a simulated ring completes a read the tick it is due.

use amphora_engine::storage::machine_profile::{DurabilityKind, MachineProfile};
use amphora_engine::storage::versioned::coro_sched::{
    slot_capacity, Cancelled, Completion, CoreCoroScheduler, CoroProbeBackend, Frame, Inspected,
    ProbeFailure, ProbeSlot, ProbeStep, ProbeTicket, StepOutcome, Sweep,
};
use amphora_engine::storage::versioned::prefetch::prefetch_read;
use amphora_engine::{LimboError, Result};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;

const KIB: usize = 1024;

/// A 1-core machine with 4 KiB pages, no large page, and the given L2.
fn machine(l2_bytes: Option<usize>) -> MachineProfile {
    MachineProfile {
        cores: 1,
        os_page_bytes: 4 * KIB,
        memory_limit_bytes: 1 << 30,
        l1d_bytes: NonZeroUsize::new(64 * KIB),
        l2_bytes: l2_bytes.and_then(NonZeroUsize::new),
        large_page_bytes: None,
        durability_kind: DurabilityKind::PosixFdatasync,
    }
}

/// SplitMix64 (Steele, Lea & Flood, OOPSLA 2014): seeded, so every run replays.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Read,
    Write(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Req {
    id: usize,
    key: u64,
    op: Op,
}

enum Body {
    Inner { seps: Vec<u64>, kids: Vec<u64> },
    Leaf { cells: Vec<(u64, u64)> },
}

/// A B-link page: keys in `[low, high)`, `right` its sibling once it has split.
struct Page {
    low: u64,
    high: Option<u64>,
    right: Option<u64>,
    body: Body,
}

/// What one probe did at its leaf, in the order the leaves were reached.
#[derive(Debug, Clone, Copy)]
struct Applied {
    id: usize,
    key: u64,
    op: Op,
    seen: Option<u64>,
}

/// A two-level B-link tree (Lehman & Yao, TODS 1981) whose leaves split at `leaf_cap` cells: a
/// split moves the upper half right and links it, so a probe that chose the old leaf before the
/// split moves right to find its key. Every page is resident.
struct Blink {
    pages: Vec<Page>,
    leaf_cap: usize,
    applied: Vec<Applied>,
    move_rights: usize,
    splits: usize,
}

const ROOT: u64 = 0;
const ROOT_LEVEL: u8 = 1;

impl Blink {
    fn new(leaf_cap: usize) -> Self {
        let root = Page {
            low: 0,
            high: None,
            right: None,
            body: Body::Inner {
                seps: Vec::new(),
                kids: vec![1],
            },
        };
        let leaf = Page {
            low: 0,
            high: None,
            right: None,
            body: Body::Leaf { cells: Vec::new() },
        };
        Self {
            pages: vec![root, leaf],
            leaf_cap,
            applied: Vec::new(),
            move_rights: 0,
            splits: 0,
        }
    }

    fn page(&self, page_id: u64) -> Result<&Page> {
        usize::try_from(page_id)
            .ok()
            .and_then(|i| self.pages.get(i))
            .ok_or_else(|| LimboError::Corrupt(format!("no page {page_id}")))
    }

    fn split(&mut self, page_id: u64) {
        let new_id = self.pages.len() as u64;
        let leaf = &mut self.pages[page_id as usize];
        let Body::Leaf { cells } = &mut leaf.body else {
            panic!("split of inner page {page_id}");
        };
        let upper = cells.split_off(cells.len() / 2);
        let sep = upper[0].0;
        let right = Page {
            low: sep,
            high: leaf.high,
            right: leaf.right,
            body: Body::Leaf { cells: upper },
        };
        leaf.high = Some(sep);
        leaf.right = Some(new_id);
        self.pages.push(right);
        let Body::Inner { seps, kids } = &mut self.pages[ROOT as usize].body else {
            panic!("the root is a leaf");
        };
        let at = seps.partition_point(|s| *s < sep);
        seps.insert(at, sep);
        kids.insert(at + 1, new_id);
        self.splits += 1;
    }

    /// The leaves' cells left to right along the right links, each checked against its fences.
    fn cells(&self) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        let mut next = Some(1u64);
        while let Some(page_id) = next {
            let page = &self.pages[page_id as usize];
            let Body::Leaf { cells } = &page.body else {
                panic!("inner page {page_id} on the leaf level");
            };
            for &(key, value) in cells {
                assert!(
                    key >= page.low,
                    "key {key} below page {page_id}'s low fence"
                );
                assert!(
                    page.high.is_none_or(|high| key < high),
                    "key {key} at or past page {page_id}'s high fence"
                );
                out.push((key, value));
            }
            next = page.right;
        }
        out
    }
}

impl CoroProbeBackend for Blink {
    type Request = Req;

    fn locate(&mut self, page_id: u64) -> Result<Frame> {
        let page = self.page(page_id)?;
        Ok(Frame::Resident {
            frame_idx: u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?,
            line: std::ptr::from_ref(page).cast::<u8>(),
        })
    }

    fn inspect(
        &mut self,
        request: &Req,
        frame_idx: u32,
        page_id: u64,
        level: u8,
    ) -> Result<Inspected> {
        if u64::from(frame_idx) != page_id {
            return Err(LimboError::InternalError(format!(
                "frame {frame_idx} read as page {page_id}"
            )));
        }
        let key = request.key;
        let page = self.page(page_id)?;
        if key < page.low {
            return Err(LimboError::InternalError(format!(
                "probe {} for key {key} reached page {page_id}, whose keys start at {}",
                request.id, page.low
            )));
        }
        if page.high.is_some_and(|high| key >= high) {
            let right = page
                .right
                .ok_or_else(|| LimboError::Corrupt("fence without a right link".into()))?;
            self.move_rights += 1;
            return Ok(Inspected::Descend {
                page_id: right,
                level,
            });
        }
        match &page.body {
            Body::Inner { seps, kids } => {
                let child = kids[seps.partition_point(|s| *s <= key)];
                Ok(Inspected::Descend {
                    page_id: child,
                    level: level - 1,
                })
            }
            Body::Leaf { .. } => {
                let leaf_cap = self.leaf_cap;
                let Body::Leaf { cells } = &mut self.pages[page_id as usize].body else {
                    unreachable!("checked a leaf above");
                };
                let at = cells.binary_search_by_key(&key, |&(k, _)| k);
                let seen = at.ok().map(|i| cells[i].1);
                if let Op::Write(value) = request.op {
                    match at {
                        Ok(i) => cells[i].1 = value,
                        Err(i) => cells.insert(i, (key, value)),
                    }
                }
                let over = cells.len() > leaf_cap;
                self.applied.push(Applied {
                    id: request.id,
                    key,
                    op: request.op,
                    seen,
                });
                if over {
                    self.split(page_id);
                }
                Ok(Inspected::Done {
                    found: seen.is_some(),
                })
            }
        }
    }

    fn submit_read(&mut self, page_id: u64, _ring_token: u32) -> Result<()> {
        Err(LimboError::InternalError(format!(
            "every page is resident, yet page {page_id} was read"
        )))
    }
}

/// Probes `requests` through `sched` on `tree` with at most `in_flight` probes submitted at once
/// and `budget` steps a sweep, refilling freed slots after each sweep: each request's `found`.
fn probe_all(
    sched: &mut CoreCoroScheduler<Req>,
    tree: &mut Blink,
    requests: &[Req],
    in_flight: usize,
    budget: usize,
) -> (Vec<Option<bool>>, usize) {
    let mut answers = vec![None; requests.len()];
    let mut outstanding: Vec<(ProbeTicket, usize)> = Vec::new();
    let mut next = 0;
    let mut peak_ready = 0;
    let hang_guard = requests.len() * 64 + 64;
    for _ in 0..hang_guard {
        while outstanding.len() < in_flight && next < requests.len() {
            let ticket = sched.submit(requests[next], ROOT, ROOT_LEVEL).unwrap();
            outstanding.push((ticket, next));
            next += 1;
        }
        peak_ready = peak_ready.max(sched.ready());
        if outstanding.is_empty() {
            return (answers, peak_ready);
        }
        sched.run(tree, budget).unwrap();
        outstanding.retain(|&(ticket, i)| match sched.take(ticket).unwrap() {
            Some(found) => {
                assert!(answers[i].is_none(), "request {i} answered twice");
                answers[i] = Some(found);
                false
            }
            None => true,
        });
    }
    panic!("probes still outstanding after {hang_guard} sweeps");
}

/// S6.1.1: 32 read and write probes interleaved on one scheduler against a B-link tree whose
/// leaves split under them answer as the same operations do, one at a time, on a `BTreeMap` in the
/// order the probes reached their leaves: every probe answers once, the probe's own answer, and
/// the tree ends holding exactly the map's cells.
#[test]
fn s6_1_1_interleaved_probes_over_splitting_blink_match_a_serial_btreemap() {
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    assert!(sched.capacity() >= 32, "capacity {}", sched.capacity());
    let mut tree = Blink::new(4);
    let mut rng = Seeded(0x6_1_1);
    let requests: Vec<Req> = (0..4096)
        .map(|id| Req {
            id,
            key: rng.below(512),
            op: if rng.below(2) == 0 {
                Op::Read
            } else {
                Op::Write(rng.next())
            },
        })
        .collect();

    let (answers, peak_ready) = probe_all(&mut sched, &mut tree, &requests, 32, 16);

    assert_eq!(peak_ready, 32, "32 probes were not in flight at once");
    assert!(
        sched.dispatch_count() > 0,
        "the multiplexer never dispatched"
    );
    assert!(tree.splits > 0, "no leaf split");
    assert!(
        tree.move_rights > 0,
        "no probe reached a leaf that split after it chose it, so no split raced a descent"
    );
    let mut seen_ids = HashSet::new();
    let mut map = BTreeMap::new();
    for applied in &tree.applied {
        assert!(
            seen_ids.insert(applied.id),
            "request {} applied twice",
            applied.id
        );
        assert_eq!(
            requests[applied.id].key, applied.key,
            "request {} applied at another key",
            applied.id
        );
        assert_eq!(requests[applied.id].op, applied.op);
        let expected = map.get(&applied.key).copied();
        assert_eq!(
            applied.seen, expected,
            "request {} saw a torn or stale cell",
            applied.id
        );
        assert_eq!(
            answers[applied.id],
            Some(expected.is_some()),
            "request {}'s ticket answered another probe's result",
            applied.id
        );
        if let Op::Write(value) = applied.op {
            map.insert(applied.key, value);
        }
    }
    assert_eq!(seen_ids.len(), requests.len(), "probes were lost");
    assert_eq!(tree.cells(), map.into_iter().collect::<Vec<_>>());
    assert_eq!(sched.vacant(), sched.capacity());
    assert_eq!(sched.active_k(), 0);
}

/// A tree of a root over one leaf per key, all resident but the `cold` leaves, whose reads the
/// simulated ring completes `delay` ticks after they are submitted.
struct Stalls {
    cold: HashSet<u64>,
    delay: u64,
    now: u64,
    in_ring: Vec<(u32, u64, u64)>,
    reads: Vec<(u64, u32)>,
    failing: Option<u64>,
}

impl Stalls {
    fn new(cold: HashSet<u64>, delay: u64) -> Self {
        Self {
            cold,
            delay,
            now: 0,
            in_ring: Vec::new(),
            reads: Vec::new(),
            failing: None,
        }
    }

    fn leaf_of(key: u64) -> u64 {
        key + 1
    }

    /// Advances to tick `now`, returning the ring tokens of the reads due by then; their pages are
    /// resident from now on.
    fn tick(&mut self, now: u64) -> Vec<u32> {
        self.now = now;
        let mut due = Vec::new();
        let cold = &mut self.cold;
        self.in_ring.retain(|&(token, page_id, at)| {
            if at <= now {
                cold.remove(&page_id);
                due.push(token);
                false
            } else {
                true
            }
        });
        due
    }
}

impl CoroProbeBackend for Stalls {
    type Request = Req;

    fn locate(&mut self, page_id: u64) -> Result<Frame> {
        if self.cold.contains(&page_id) {
            return Ok(Frame::Missing);
        }
        Ok(Frame::Resident {
            frame_idx: u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?,
            line: std::ptr::from_ref(&self.now).cast::<u8>(),
        })
    }

    fn inspect(
        &mut self,
        request: &Req,
        _frame_idx: u32,
        page_id: u64,
        level: u8,
    ) -> Result<Inspected> {
        if self.failing == Some(page_id) {
            return Err(LimboError::Corrupt(format!(
                "page {page_id} fails its checksum"
            )));
        }
        if page_id == ROOT {
            return Ok(Inspected::Descend {
                page_id: Self::leaf_of(request.key),
                level: level - 1,
            });
        }
        assert_eq!(
            page_id,
            Self::leaf_of(request.key),
            "probe {} on another key's leaf",
            request.id
        );
        Ok(Inspected::Done { found: true })
    }

    fn submit_read(&mut self, page_id: u64, ring_token: u32) -> Result<()> {
        assert!(
            self.in_ring
                .iter()
                .all(|&(token, _, _)| token != ring_token),
            "ring token {ring_token} issued twice while in flight"
        );
        self.in_ring
            .push((ring_token, page_id, self.now + self.delay));
        self.reads.push((page_id, ring_token));
        Ok(())
    }
}

/// Steps a probe of two levels takes when its leaf is resident: locate and read the root, locate
/// and read the leaf.
const STEPS_PER_PROBE: usize = 4;

/// S6.1.2: with 1% of keys on leaves whose reads complete 100 ticks late, every probe of a
/// resident leaf completes in the sweep of the tick it was submitted, never behind a parked slow
/// probe, and each slow probe completes in the sweep of the tick its read lands.
#[test]
fn s6_1_2_cached_probes_finish_in_one_sweep_while_slow_reads_stay_parked() {
    const KEYS: u64 = 1000;
    const DELAY: u64 = 100;
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let cold_keys: HashSet<u64> = (0..KEYS).filter(|key| key % 100 == 7).collect();
    assert_eq!(cold_keys.len() as u64 * 100, KEYS);
    let mut ring = Stalls::new(
        cold_keys.iter().map(|&key| Stalls::leaf_of(key)).collect(),
        DELAY,
    );
    let budget = sched.capacity() * STEPS_PER_PROBE;

    let mut outstanding: Vec<(ProbeTicket, u64, u64)> = Vec::new();
    let mut finished: HashMap<u64, (u64, u64)> = HashMap::new();
    let mut next_key = 0;
    let mut beside_parked = 0;
    for now in 0..(KEYS + DELAY + 2) {
        for token in ring.tick(now) {
            assert_eq!(sched.complete_io(token).unwrap(), Completion::Resumed);
        }
        while sched.vacant() > 0 && next_key < KEYS {
            let ticket = sched
                .submit(
                    Req {
                        id: next_key as usize,
                        key: next_key,
                        op: Op::Read,
                    },
                    ROOT,
                    ROOT_LEVEL,
                )
                .unwrap();
            outstanding.push((ticket, next_key, now));
            next_key += 1;
        }
        let sweep = sched.run(&mut ring, budget).unwrap();
        assert_eq!(
            sched.ready(),
            0,
            "tick {now}: the sweep left ready probes ({sweep:?})"
        );
        let parked_now = sched.waiting();
        outstanding.retain(
            |&(ticket, key, submitted)| match sched.take(ticket).unwrap() {
                Some(found) => {
                    assert!(found);
                    if parked_now > 0 && !cold_keys.contains(&key) {
                        beside_parked += 1;
                    }
                    assert!(
                        finished.insert(key, (submitted, now)).is_none(),
                        "key {key} finished twice"
                    );
                    false
                }
                None => true,
            },
        );
        if finished.len() as u64 == KEYS {
            break;
        }
    }

    assert_eq!(finished.len() as u64, KEYS, "probes were lost");
    for (&key, &(submitted, done)) in &finished {
        if cold_keys.contains(&key) {
            assert_eq!(done, submitted + DELAY, "slow key {key}");
        } else {
            assert_eq!(
                done,
                submitted,
                "cached key {key} waited {} ticks",
                done - submitted
            );
        }
    }
    assert!(
        beside_parked > 0,
        "no cached probe ran while a slow one was parked"
    );
    assert_eq!(
        ring.reads.len(),
        cold_keys.len(),
        "a resident page was read, or a cold one twice"
    );
    assert_eq!(
        (sched.vacant(), sched.waiting(), sched.draining()),
        (sched.capacity(), 0, 0)
    );
}

/// S6.1.3: a lone probe is in flight alone (`active_k == 1`) and runs straight through, by the
/// bypass, with no multiplexer dispatch, however many lone probes follow one another; and the
/// scheduler's per-probe state is all `Copy`, so it can own no heap memory to allocate.
#[test]
fn s6_1_3_single_client_bypasses_the_multiplexer() {
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let capacity = sched.capacity();
    let mut tree = Blink::new(4);
    let mut map = BTreeMap::new();
    let mut rng = Seeded(0x6_1_3);
    for id in 0..1000 {
        let key = rng.below(256);
        let op = if id % 2 == 0 {
            Op::Write(rng.next())
        } else {
            Op::Read
        };
        let ticket = sched.submit(Req { id, key, op }, ROOT, ROOT_LEVEL).unwrap();
        assert_eq!(sched.active_k(), 1);
        let sweep = sched.run(&mut tree, usize::MAX).unwrap();
        assert_eq!(sweep.finished, 1);
        let expected = map.get(&key).copied();
        assert_eq!(sched.take(ticket).unwrap(), Some(expected.is_some()));
        if let Op::Write(value) = op {
            map.insert(key, value);
        }
        assert_eq!(sched.direct_bypass_count(), id as u64 + 1);
        assert_eq!(sched.capacity(), capacity);
    }
    assert_eq!(
        sched.dispatch_count(),
        0,
        "a lone probe went through the multiplexer"
    );
    assert!(tree.splits > 0);
    assert_eq!(tree.cells(), map.into_iter().collect::<Vec<_>>());

    fn owns_no_heap<T: Copy>() {}
    owns_no_heap::<ProbeSlot<Req>>();
    owns_no_heap::<ProbeStep>();
    owns_no_heap::<ProbeTicket>();
    owns_no_heap::<Sweep>();
    owns_no_heap::<StepOutcome>();
    owns_no_heap::<Cancelled>();
    owns_no_heap::<Completion>();
}

/// S6.1.4: a probe cancelled while its read is in flight answers `Interrupt` at once; its slot
/// can't be reused while the read is outstanding; the late completion drains it without a leaked
/// mask bit; a second report of the same token is refused; and the slot is then reused at once.
#[test]
fn s6_1_4_cancel_while_waiting_io_drains_the_late_completion() {
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let capacity = sched.capacity();
    let mut ring = Stalls::new([Stalls::leaf_of(0)].into(), 100);
    let budget = capacity * STEPS_PER_PROBE;

    let slow = sched
        .submit(
            Req {
                id: 0,
                key: 0,
                op: Op::Read,
            },
            ROOT,
            ROOT_LEVEL,
        )
        .unwrap();
    assert_eq!(sched.run(&mut ring, budget).unwrap().parked, 1);
    let ProbeStep::WaitingIo {
        ring_token,
        page_id,
        ..
    } = sched.step(slow).unwrap()
    else {
        panic!("the slow probe isn't waiting on its read");
    };
    assert_eq!(ring.reads, vec![(page_id, ring_token)]);

    let cancelled = sched.cancel(slow).unwrap();
    assert_eq!(cancelled, Cancelled::Draining { ring_token });
    assert!(matches!(cancelled.refusal(), LimboError::Interrupt));
    assert_eq!(ring.in_ring.len(), 1, "the cancel waited for the read");
    assert!(matches!(
        sched.take(slow),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        sched.step(slow),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        sched.cancel(slow),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(
        (sched.draining(), sched.active_k(), sched.vacant()),
        (1, 0, capacity - 1)
    );

    let others: Vec<ProbeTicket> = (1..capacity as u64)
        .map(|key| {
            sched
                .submit(
                    Req {
                        id: key as usize,
                        key,
                        op: Op::Read,
                    },
                    ROOT,
                    ROOT_LEVEL,
                )
                .unwrap()
        })
        .collect();
    assert!(others.iter().all(|ticket| ticket.slot() != slow.slot()));
    assert!(matches!(
        sched.submit(
            Req {
                id: 0,
                key: 0,
                op: Op::Read
            },
            ROOT,
            ROOT_LEVEL
        ),
        Err(LimboError::Busy)
    ));
    sched.run(&mut ring, budget).unwrap();
    for ticket in others {
        assert_eq!(sched.take(ticket).unwrap(), Some(true));
    }
    assert_eq!((sched.draining(), sched.vacant()), (1, capacity - 1));

    assert_eq!(ring.tick(100), vec![ring_token]);
    assert_eq!(sched.complete_io(ring_token).unwrap(), Completion::Drained);
    assert_eq!(
        (
            sched.draining(),
            sched.waiting(),
            sched.ready(),
            sched.vacant()
        ),
        (0, 0, 0, capacity)
    );
    assert!(matches!(
        sched.complete_io(ring_token),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(sched.vacant(), capacity);

    let again = sched
        .submit(
            Req {
                id: 0,
                key: 0,
                op: Op::Read,
            },
            ROOT,
            ROOT_LEVEL,
        )
        .unwrap();
    assert_eq!(again.slot(), slow.slot());
    assert_eq!(sched.run(&mut ring, budget).unwrap().finished, 1);
    assert_eq!(sched.take(again).unwrap(), Some(true));
}

/// S6.1.4, deadline: a statement's deadline passing while its probe waits on a read is a cancel at
/// that tick; the read completing long after drains the slot, and a probe cancelled while ready
/// frees its slot at once.
#[test]
fn s6_1_4_deadline_expiry_while_waiting_io_refuses_at_the_deadline_tick() {
    const DEADLINE: u64 = 10;
    const DELAY: u64 = 100;
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let capacity = sched.capacity();
    let mut ring = Stalls::new([Stalls::leaf_of(5)].into(), DELAY);
    let budget = capacity * STEPS_PER_PROBE;

    let slow = sched
        .submit(
            Req {
                id: 5,
                key: 5,
                op: Op::Read,
            },
            ROOT,
            ROOT_LEVEL,
        )
        .unwrap();
    let mut refused_at = None;
    let mut drained_at = None;
    for now in 0..=DELAY {
        for token in ring.tick(now) {
            assert_eq!(sched.complete_io(token).unwrap(), Completion::Drained);
            drained_at = Some(now);
        }
        sched.run(&mut ring, budget).unwrap();
        if refused_at.is_none() {
            assert_eq!(sched.take(slow).unwrap(), None, "tick {now}");
            if now == DEADLINE {
                let cancelled = sched.cancel(slow).unwrap();
                assert!(matches!(cancelled, Cancelled::Draining { .. }));
                assert!(matches!(cancelled.refusal(), LimboError::Interrupt));
                refused_at = Some(now);
            }
        }
    }
    assert_eq!(refused_at, Some(DEADLINE));
    assert_eq!(drained_at, Some(DELAY));
    assert_eq!((sched.vacant(), sched.draining()), (capacity, 0));

    let ready = sched
        .submit(
            Req {
                id: 6,
                key: 6,
                op: Op::Read,
            },
            ROOT,
            ROOT_LEVEL,
        )
        .unwrap();
    assert_eq!(sched.cancel(ready).unwrap(), Cancelled::Freed);
    assert_eq!(sched.vacant(), capacity);
    assert!(matches!(
        sched.take(ready),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        sched.complete_io(u32::MAX),
        Err(LimboError::InvalidArgument(_))
    ));
}

/// A probe the backend refuses mid-descent ends the sweep with its own ticket and the backend's
/// typed refusal, frees its slot, and leaves the other probes to finish on the next sweep.
#[test]
fn a_refused_step_returns_its_probe_and_error_and_keeps_the_others() {
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let capacity = sched.capacity();
    let mut ring = Stalls::new(HashSet::new(), 1);
    ring.failing = Some(Stalls::leaf_of(3));
    let tickets: Vec<ProbeTicket> = (0..8u64)
        .map(|key| {
            sched
                .submit(
                    Req {
                        id: key as usize,
                        key,
                        op: Op::Read,
                    },
                    ROOT,
                    ROOT_LEVEL,
                )
                .unwrap()
        })
        .collect();

    let ProbeFailure { ticket, error } = sched.run(&mut ring, usize::MAX).unwrap_err();
    assert_eq!(ticket, tickets[3]);
    assert!(matches!(error, LimboError::Corrupt(_)));
    assert!(matches!(
        sched.take(ticket),
        Err(LimboError::InvalidArgument(_))
    ));

    ring.failing = None;
    sched.run(&mut ring, usize::MAX).unwrap();
    for (key, &ticket) in tickets.iter().enumerate() {
        if key != 3 {
            assert_eq!(sched.take(ticket).unwrap(), Some(true), "key {key}");
        }
    }
    assert_eq!(sched.vacant(), capacity);
}

/// The step budget ends a sweep mid-descent with the probes kept where they stopped; the next
/// sweep finishes them.
#[test]
fn a_spent_budget_pauses_the_sweep_without_losing_a_probe() {
    let mut sched = CoreCoroScheduler::<Req>::new(&machine(Some(4 * 1024 * KIB))).unwrap();
    let mut ring = Stalls::new(HashSet::new(), 1);
    let tickets: Vec<ProbeTicket> = (0..4u64)
        .map(|key| {
            sched
                .submit(
                    Req {
                        id: key as usize,
                        key,
                        op: Op::Read,
                    },
                    ROOT,
                    ROOT_LEVEL,
                )
                .unwrap()
        })
        .collect();

    let first = sched.run(&mut ring, 3).unwrap();
    assert_eq!(
        first,
        Sweep {
            steps: 3,
            finished: 0,
            parked: 0
        }
    );
    assert_eq!(sched.ready(), 4);
    let rest = sched.run(&mut ring, usize::MAX).unwrap();
    assert_eq!(rest.steps + first.steps, 4 * STEPS_PER_PROBE);
    assert_eq!(rest.finished, 4);
    for ticket in tickets {
        assert_eq!(sched.take(ticket).unwrap(), Some(true));
    }
}

/// With no L2 size from the system, the slots are as many as fit in a slab allocation unit (the
/// 4 KiB page here), between 1 and 64, and the scheduler takes exactly that many probes; a stated
/// L2 bounds them the same way.
#[test]
fn l2_unknown_falls_back_to_the_slab_unit_within_one_to_sixty_four_slots() {
    let slot = std::mem::size_of::<ProbeSlot<Req>>();
    let unknown = machine(None);
    let capacity = slot_capacity::<Req>(&unknown);
    assert!((1..=64).contains(&capacity), "capacity {capacity}");
    let unit = unknown.slab_align_bytes();
    assert_eq!(unit, 4 * KIB);
    assert!(capacity * slot <= unit);
    assert!(capacity == 64 || (capacity + 1) * slot > unit);

    let mut sched = CoreCoroScheduler::<Req>::new(&unknown).unwrap();
    assert_eq!(sched.capacity(), capacity);
    let mut tree = Blink::new(4);
    let tickets: Vec<ProbeTicket> = (0..capacity)
        .map(|id| {
            sched
                .submit(
                    Req {
                        id,
                        key: id as u64,
                        op: Op::Write(id as u64),
                    },
                    ROOT,
                    ROOT_LEVEL,
                )
                .unwrap()
        })
        .collect();
    assert!(matches!(
        sched.submit(
            Req {
                id: 0,
                key: 0,
                op: Op::Read
            },
            ROOT,
            ROOT_LEVEL
        ),
        Err(LimboError::Busy)
    ));
    sched.run(&mut tree, usize::MAX).unwrap();
    for ticket in tickets {
        assert_eq!(sched.take(ticket).unwrap(), Some(false));
    }
    assert_eq!(tree.cells().len(), capacity);

    assert_eq!(slot_capacity::<Req>(&machine(Some(3 * slot))), 3);
    assert_eq!(slot_capacity::<Req>(&machine(Some(3 * slot + slot - 1))), 3);
    assert_eq!(slot_capacity::<Req>(&machine(Some(1))), 1);
    assert_eq!(slot_capacity::<Req>(&machine(Some(usize::MAX))), 64);
}

/// The prefetch hint never reads or faults: a buffer prefetched line by line, and null and
/// dangling addresses, leave every byte as it was.
#[test]
fn prefetch_is_a_hint_for_any_address() {
    let bytes: Vec<u8> = (0..=255).collect();
    for line in bytes.chunks(64) {
        prefetch_read(line.as_ptr());
    }
    prefetch_read(std::ptr::null());
    prefetch_read(std::ptr::dangling::<u8>());
    prefetch_read(bytes.as_ptr().wrapping_add(1 << 40));
    assert_eq!(bytes, (0..=255).collect::<Vec<u8>>());
}
