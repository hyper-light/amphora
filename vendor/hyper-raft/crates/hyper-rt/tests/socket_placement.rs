//! Which shards serve sockets (`hyper_rt::tcp::SocketPlacement`): the count found by measuring requests,
//! connections placed and sessions moved as it says, and every connection counted once wherever it went. Every
//! wait runs under a hang guard ([`HANG`]), so a lost session fails the test instead of stalling the suite.

// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc,
    clippy::cognitive_complexity
)]

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use hyper_rt::error::RtError;
use hyper_rt::futures::{now_ns, within, yield_now};
use hyper_rt::local::{self, LocalListener, LocalStream};
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig};
use hyper_rt::shard::ShardId;
use hyper_rt::task::Admission;
use hyper_rt::tcp::{self, ConnectionBudget, Ipv4Addr, SocketAddr, SocketPlacement, TcpStream};

/// Shape: the shards serving.
const SHARDS: u16 = 4;
/// Shape: the listener's accept queue: every connection may be pending at once.
const BACKLOG: u32 = 64;
/// Hang guard: how long any one wait may take before the test fails rather than hangs; a step takes
/// microseconds.
const HANG: Duration = Duration::from_secs(20);

fn config(shards: u16, tasks: usize) -> RuntimeConfig {
    RuntimeConfig {
        shards,
        tasks_per_shard: tasks,
        timers_per_shard: 64,
        interests_per_shard: 64,
        ring_entries: 64,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

/// A socket path of this test's own, short enough for `sun_path` (104 bytes on macOS), removed when it
/// drops, so a failing test leaves no socket file behind.
struct SocketPath(PathBuf);

impl SocketPath {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hrt-{}-{name}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

impl Deref for SocketPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// `wait` under the hang guard.
async fn guarded<T>(wait: impl Future<Output = T>) -> T {
    within(u64::try_from(HANG.as_nanos()).unwrap(), wait)
        .await
        .unwrap()
        .expect("within the hang guard")
}

/// Tells `placement` of requests from the shard `on`, each as long as `took` says at the count then in force,
/// until `enough` of the requests told and the count. Returns the count before each request.
fn tell(
    rt: &Runtime,
    on: ShardId,
    placement: SocketPlacement,
    took: fn(usize) -> u64,
    enough: fn(usize, usize) -> bool,
) -> mpsc::Receiver<Vec<usize>> {
    let (done, told) = mpsc::channel();
    rt.spawn_on(on, async move {
        let mut counts = Vec::new();
        while !enough(counts.len(), placement.active_shards()) {
            assert!(counts.len() < 10_000_000, "the count never came");
            let count = placement.active_shards();
            placement.record_request(Duration::from_nanos(took(count)));
            counts.push(count);
            if counts.len() % 64 == 0 {
                yield_now().await;
            }
        }
        done.send(counts).unwrap();
    })
    .unwrap();
    told
}

/// A load that fewer shards answer sooner, as calls that contend for one lock a process are.
fn fewer(count: usize) -> u64 {
    10_000 + 1_000 * u64::try_from(count).unwrap()
}

/// A load that more shards answer sooner, as work that fills a core is.
fn more(count: usize) -> u64 {
    1_000_000 / u64::try_from(count).unwrap()
}

/// A load two shards answer soonest.
fn two(count: usize) -> u64 {
    10_000 + 1_000 * u64::try_from(count.abs_diff(2)).unwrap()
}

/// The streams of both kinds, as a session and its client use them.
trait Wire: tcp::MovableStream {
    async fn take(&self, buf: &mut [u8]) -> usize;
    async fn give(&self, bytes: &[u8]) -> bool;
    fn placed(&self) -> Option<SocketPlacement>;

    /// Reads exactly `N` bytes under the hang guard, or none at the stream's end.
    async fn exactly<const N: usize>(&self) -> Option<[u8; N]> {
        let mut bytes = [0u8; N];
        let mut got = 0;
        while got < N {
            match guarded(self.take(&mut bytes[got..])).await {
                0 => return None,
                n => got += n,
            }
        }
        Some(bytes)
    }
}

macro_rules! wire {
    ($stream:ty) => {
        impl Wire for $stream {
            async fn take(&self, buf: &mut [u8]) -> usize {
                self.read(buf).await.unwrap_or(0)
            }

            async fn give(&self, bytes: &[u8]) -> bool {
                self.write_all(bytes).await.is_ok()
            }

            fn placed(&self) -> Option<SocketPlacement> {
                self.placement()
            }
        }
    };
}

wire!(TcpStream);
wire!(LocalStream);

/// The shard this runs on.
fn here() -> u16 {
    hyper_rt::registry::current_shard().unwrap()
}

/// What a session's answer says: the shard that served it, how many requests the session answered, this one
/// included, and what became of the move it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Answer {
    shard: u16,
    served: u16,
    refusal: u8,
}

impl Answer {
    fn bytes(self) -> [u8; 5] {
        let ([a, b], [c, d]) = (self.shard.to_le_bytes(), self.served.to_le_bytes());
        [a, b, c, d, self.refusal]
    }

    fn of([a, b, c, d, refusal]: [u8; 5]) -> Self {
        Self {
            shard: u16::from_le_bytes([a, b]),
            served: u16::from_le_bytes([c, d]),
            refusal,
        }
    }
}

/// A request for an answer alone, after which the session goes where its placement says.
const ASK: u16 = u16::MAX - 1;
/// What the answer to a request to move says of a move refused for `error`.
fn refusal_of(error: &RtError) -> u8 {
    match error {
        RtError::ShardGone { .. } => 1,
        RtError::ControlFull { .. } => 2,
        _ => 3,
    }
}

/// Answers each two-byte request, a shard to move to or [`ASK`], with an [`Answer`]. A move asked for is made
/// before the answer, so the answer comes from where the session then is.
async fn session<W: Wire>(mut stream: W, mut served: u16) {
    while let Some(request) = stream.exactly::<2>().await.map(u16::from_le_bytes) {
        served += 1;
        let mut refusal = 0;
        if request != ASK {
            let placement = stream.placed().expect("a served stream is placed");
            let resume = |stream: W, served: u16| async move {
                let answer = Answer {
                    shard: here(),
                    served,
                    refusal: 0,
                };
                if stream.give(&answer.bytes()).await {
                    session(stream, served).await;
                }
            };
            match placement.migrate(stream, served, ShardId(request), resume) {
                Ok(()) => return,
                Err((kept, state, error)) => {
                    assert_eq!(state, served, "the state came back as it was");
                    stream = kept;
                    refusal = refusal_of(&error);
                }
            }
        }
        let answer = Answer {
            shard: here(),
            served,
            refusal,
        };
        if !stream.give(&answer.bytes()).await {
            return;
        }
        let placement = stream.placed().expect("a served stream is placed");
        if let Some(target) = placement.shed_target() {
            match placement.migrate(stream, served, target, session) {
                Ok(()) => return,
                Err((kept, _, _)) => stream = kept,
            }
        }
    }
}

/// Sends `request` and reads its answer.
async fn ask<W: Wire>(stream: &W, request: u16) -> Answer {
    assert!(stream.give(&request.to_le_bytes()).await);
    Answer::of(stream.exactly::<5>().await.expect("answered, not closed"))
}

/// What a served address says of its connections: the open ones by shard, and the budget's.
fn open(serving: &[(ShardId, u64)]) -> Vec<u64> {
    serving.iter().map(|(_, open)| *open).collect()
}

/// Waits until `settled`, for what another shard does after its answer left.
fn until(settled: impl Fn() -> bool, what: &str) {
    let began = std::time::Instant::now();
    while !settled() {
        assert!(began.elapsed() < HANG, "{what}");
        std::thread::yield_now();
    }
}

/// Do (T-T1-RT-PLACE-1): tell a four-shard runtime's placement, from one shard, of requests two shards answer
/// soonest, then of ones all four do. Expect: four shards serve until it is told, two almost throughout once
/// found, and four again once the load changed.
#[test]
fn the_count_follows_the_load_down_and_up() {
    let rt = Runtime::start(&config(SHARDS, 64)).unwrap();
    let path = SocketPath::new("follow");
    let budget = ConnectionBudget::new(1).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget, |_: LocalStream| async {}).unwrap();
    let placement = serving.placement();
    assert_eq!(placement.active_shards(), 4);
    let on = rt.shard_ids()[0];
    for (took, best) in [(two as fn(usize) -> u64, 2), (more, 4), (fewer, 1)] {
        let counts = tell(&rt, on, placement, took, |told, _| told == 400_000)
            .recv_timeout(HANG)
            .unwrap();
        let later = &counts[counts.len() / 2..];
        let at_best = later.iter().filter(|count| **count == best).count();
        assert!(
            at_best * 10 > later.len() * 9,
            "{at_best} of {} requests at {best} shards",
            later.len()
        );
    }
    rt.shutdown().unwrap();
}

/// Do (T-T1-RT-PLACE-2): tell the placement of the same load from every shard at once, two addresses of one
/// runtime told apart. Expect: one count for both, which settles as one shard's does: the shards that close a
/// block together close it once.
#[test]
fn shards_that_tell_at_once_settle_on_one_count_for_every_address() {
    let rt = Runtime::start(&config(SHARDS, 64)).unwrap();
    let path = SocketPath::new("shared");
    let budget = ConnectionBudget::new(1).unwrap();
    let over_path = local::serve(
        &rt,
        &path,
        BACKLOG,
        budget.clone(),
        |_: LocalStream| async {},
    )
    .unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let over_tcp = tcp::serve(&rt, addr, BACKLOG, budget, |_: TcpStream| async {}).unwrap();
    let placements = [over_path.placement(), over_tcp.placement()];
    let told: Vec<_> = rt
        .shard_ids()
        .iter()
        .zip(placements.iter().cycle())
        .map(|(shard, placement)| tell(&rt, *shard, *placement, two, |told, _| told == 400_000))
        .collect();
    for told in told {
        let counts = told.recv_timeout(HANG).unwrap();
        let later = &counts[counts.len() / 2..];
        let at_best = later.iter().filter(|count| **count == 2).count();
        assert!(
            at_best * 10 > later.len() * 9,
            "{at_best} of {}",
            later.len()
        );
    }
    assert_eq!(placements[0].active_shards(), placements[1].active_shards());
    rt.shutdown().unwrap();
    assert_eq!(std::mem::size_of_val(&placements[0]), 16, "a value to copy");
}

/// The end-to-end course of [`sessions_follow_the_count_over_a_local_socket`] for one kind of stream.
fn follow<W: Wire>(
    rt: &Runtime,
    placement: SocketPlacement,
    budget: &ConnectionBudget,
    shards: impl Fn() -> Vec<(ShardId, u64)>,
    streams: Vec<W>,
    clients: &mut LocalRuntime,
) {
    let sessions = streams.len();
    let on = rt.shard_ids()[0];
    let first = on.0;
    let total = u64::try_from(sessions).unwrap();
    until(
        || open(&shards()).iter().sum::<u64>() == total,
        "every connection is counted",
    );

    tell(rt, on, placement, fewer, |_, count| count == 1)
        .recv_timeout(HANG)
        .unwrap();
    let (streams, answers) = clients
        .block_on(async move {
            let mut answers = Vec::new();
            for _ in 0..2 {
                answers.clear();
                for stream in &streams {
                    answers.push(ask(stream, ASK).await);
                }
            }
            (streams, answers)
        })
        .unwrap();
    assert!(
        answers.iter().all(|answer| *answer
            == Answer {
                shard: first,
                served: 2,
                refusal: 0
            }),
        "the second request of each is answered on the one shard serving: {answers:?}"
    );
    assert_eq!(open(&shards()), [total, 0, 0, 0]);
    assert_eq!(
        budget.open(),
        total,
        "a move takes no slot and gives none back"
    );

    tell(rt, on, placement, more, |_, count| count == 4)
        .recv_timeout(HANG)
        .unwrap();
    let (streams, answers) = clients
        .block_on(async move {
            let mut answers = Vec::new();
            for _ in 0..3 {
                answers.clear();
                for stream in &streams {
                    answers.push(ask(stream, ASK).await);
                }
            }
            (streams, answers)
        })
        .unwrap();
    assert!(
        answers.iter().all(|answer| answer.served == 5),
        "{answers:?}"
    );
    let each = total / u64::from(SHARDS);
    assert_eq!(open(&shards()), [each; 4], "spread over every shard again");
    assert_eq!(budget.open(), total);

    drop(streams);
    clients.run_until_idle();
    until(
        || budget.open() == 0,
        "every slot came back as its client left",
    );
    assert_eq!(open(&shards()), [0; 4]);
}

/// Do (T-T1-RT-PLACE-3): hold eight sessions open on four shards, bring the count to one, ask each for two
/// answers, bring the count to four and ask each for three more, and close. Expect: each session answers on the
/// one shard from its second request on and evenly on the four after, its own count of requests never broken;
/// every connection counted once throughout, on the shard that serves it and in the budget.
#[test]
fn sessions_follow_the_count_over_a_local_socket() {
    let rt = Runtime::start(&config(SHARDS, 64)).unwrap();
    let path = SocketPath::new("sessions");
    let budget = ConnectionBudget::new(8).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let streams = clients
        .block_on(async move {
            let mut streams = Vec::new();
            for _ in 0..8 {
                streams.push(guarded(LocalStream::connect(&at)).await.unwrap());
            }
            streams
        })
        .unwrap();
    let shards = || serving.open();
    follow(
        &rt,
        serving.placement(),
        &budget,
        shards,
        streams,
        &mut clients,
    );
    rt.shutdown().unwrap();
}

/// [`sessions_follow_the_count_over_a_local_socket`] over TCP, where Linux's kernel spreads the connections over
/// every shard's listener whatever the count says.
#[test]
fn sessions_follow_the_count_over_tcp() {
    let rt = Runtime::start(&config(SHARDS, 64)).unwrap();
    let budget = ConnectionBudget::new(8).unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let serving = tcp::serve(&rt, addr, BACKLOG, budget.clone(), |stream| {
        session::<TcpStream>(stream, 0)
    })
    .unwrap();
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let addr = serving.local_addr();
    let streams = clients
        .block_on(async move {
            let mut streams = Vec::new();
            for _ in 0..8 {
                streams.push(guarded(TcpStream::connect(addr)).await.unwrap());
            }
            streams
        })
        .unwrap();
    let shards = || serving.open();
    follow(
        &rt,
        serving.placement(),
        &budget,
        shards,
        streams,
        &mut clients,
    );
    rt.shutdown().unwrap();
}

/// Do (T-T1-RT-PLACE-4): bring the count to two of four shards, then connect six clients to a runtime whose
/// shards hold ten tasks, then six more. Expect: the first six on the two shards that serve, three each; the
/// next fill those to the five they have room for (a connection handed over takes two tasks until it runs) and
/// go on to the others, none refused.
#[test]
fn new_connections_go_where_sockets_are_served_until_those_shards_are_full() {
    let rt = Runtime::start(&config(SHARDS, 10)).unwrap();
    let path = SocketPath::new("places");
    let budget = ConnectionBudget::new(64).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    tell(
        &rt,
        rt.shard_ids()[0],
        serving.placement(),
        two,
        |_, count| count == 2,
    )
    .recv_timeout(HANG)
    .unwrap();
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let mut held = Vec::new();
    let serving_two = [rt.shard_ids()[0].0, rt.shard_ids()[1].0];
    for expected in [[3, 3, 0, 0], [5, 5, 1, 1]] {
        let at = path.to_path_buf();
        held.extend(
            clients
                .block_on(async move {
                    let mut streams = Vec::new();
                    for _ in 0..6 {
                        let stream = guarded(LocalStream::connect(&at)).await.unwrap();
                        let answer = ask(&stream, ASK).await;
                        assert_eq!(answer.served, 1);
                        assert!(
                            expected[2] > 0 || serving_two.contains(&answer.shard),
                            "accepted where sockets are served: {answer:?}"
                        );
                        streams.push(stream);
                    }
                    streams
                })
                .unwrap(),
        );
        assert_eq!(open(&serving.open()), expected);
    }
    assert_eq!(budget.open(), 12);
    rt.shutdown().unwrap();
}

/// Do (T-T1-RT-PLACE-5): ask a session to move to a shard of no runtime, to a shard of another runtime, and to
/// one whose control queue is full. Expect: each refused with its reason, and the session going on where it
/// was, its state and its place in the counts as they were; then, the queue drained, moved there.
#[test]
fn a_refused_move_leaves_the_session_where_it_was() {
    let rt = Runtime::start(&config(2, 64)).unwrap();
    let other = Runtime::start(&config(1, 64)).unwrap();
    let path = SocketPath::new("refused");
    let budget = ConnectionBudget::new(1).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let [home, busy] = [rt.shard_ids()[0], rt.shard_ids()[1]];
    let strangers = [u16::MAX - 2, other.shard_ids()[0].0];

    // The target held inside one poll, so nothing drains its queue while it fills.
    let (holding, held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    rt.spawn_on(busy, async move {
        holding.send(()).unwrap();
        released.recv().unwrap();
    })
    .unwrap();
    held.recv_timeout(HANG).unwrap();
    until(
        || {
            matches!(
                rt.spawn_on(busy, async {}),
                Err(RtError::ControlFull { .. })
            )
        },
        "the queue fills",
    );

    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let (stream, answers) = clients
        .block_on(async move {
            let stream = guarded(LocalStream::connect(&at)).await.unwrap();
            let mut answers = Vec::new();
            for target in [strangers[0], strangers[1], busy.0] {
                answers.push(ask(&stream, target).await);
            }
            (stream, answers)
        })
        .unwrap();
    let stayed = |served, refusal| Answer {
        shard: home.0,
        served,
        refusal,
    };
    assert_eq!(answers, [stayed(1, 1), stayed(2, 1), stayed(3, 2)]);
    assert_eq!(open(&serving.open()), [1, 0]);
    assert_eq!(budget.open(), 1);

    release.send(()).unwrap();
    until(|| rt.spawn_on(busy, async {}).is_ok(), "the queue drains");
    let (stream, moved) = clients
        .block_on(async move {
            let moved = ask(&stream, busy.0).await;
            (stream, moved)
        })
        .unwrap();
    assert_eq!((moved.shard, moved.served, moved.refusal), (busy.0, 4, 0));
    drop(stream);
    rt.shutdown().unwrap();
    other.shutdown().unwrap();
    assert_eq!((budget.open(), open(&serving.open())), (0, vec![0, 0]));
}

/// Do (T-T1-RT-PLACE-6): fill a shard's tasks and ask a session to move there. Expect: the shard has no task for
/// it, and the session goes on where it was, counted there.
#[test]
fn a_session_sent_to_a_shard_without_a_task_to_spare_comes_back() {
    let rt = Runtime::start(&config(2, 8)).unwrap();
    let path = SocketPath::new("full");
    let budget = ConnectionBudget::new(1).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let [home, full] = [rt.shard_ids()[0], rt.shard_ids()[1]];
    let fill = || {
        let receipt = rt
            .spawn_on_with_receipt(full, std::future::pending::<()>())
            .unwrap();
        matches!(receipt.wait_blocking().unwrap(), Admission::Refused(_))
    };
    until(fill, "the shard's tasks run out");
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let (stream, answers) = clients
        .block_on(async move {
            let stream = guarded(LocalStream::connect(&at)).await.unwrap();
            let answers = [ask(&stream, full.0).await, ask(&stream, ASK).await];
            (stream, answers)
        })
        .unwrap();
    assert_eq!(answers.map(|answer| answer.shard), [home.0; 2]);
    assert_eq!(answers.map(|answer| answer.served), [1, 2]);
    assert_eq!(open(&serving.open()), [1, 0]);
    assert_eq!(budget.open(), 1);
    drop(stream);
    rt.shutdown().unwrap();
    assert_eq!(budget.open(), 0);
}

/// Do (T-T1-RT-PLACE-7): have sixteen sessions move at every one of their requests, all at once, to a shard each
/// request names, and stop the runtime while they do. Expect: no request of any session lost or answered twice
/// until then; and, once the runtime stopped, no connection left in the budget or on a shard.
#[test]
fn counts_stay_exact_through_moves_and_a_shutdown_in_their_midst() {
    let rt = Runtime::start(&config(SHARDS, 128)).unwrap();
    let path = SocketPath::new("churn");
    let budget = ConnectionBudget::new(16).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let ids: Vec<u16> = rt.shard_ids().iter().map(|shard| shard.0).collect();
    let (tell, progress) = mpsc::channel();
    let at = path.to_path_buf();
    let clients = std::thread::spawn(move || {
        let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
        for client in 0..16usize {
            let (at, ids, tell) = (at.clone(), ids.clone(), tell.clone());
            clients
                .spawn(async move {
                    let stream = guarded(LocalStream::connect(&at)).await.unwrap();
                    for request in 1u16.. {
                        let target = ids[(client + usize::from(request)) % ids.len()];
                        if !stream.give(&target.to_le_bytes()).await {
                            return;
                        }
                        let Some(answer) = stream.exactly::<5>().await.map(Answer::of) else {
                            return;
                        };
                        let moved = Answer {
                            shard: target,
                            served: request,
                            refusal: 0,
                        };
                        // A runtime stopping refuses a move, and the session answers from where it stays.
                        if answer.refusal == 0 {
                            assert_eq!(answer, moved);
                        }
                        assert_eq!(answer.served, request, "answered once, in order");
                        if request == 500 {
                            tell.send(()).unwrap();
                        }
                    }
                })
                .unwrap();
        }
        drop(tell);
        clients
            .block_on(async {
                while hyper_rt::futures::shard_counters().unwrap().completed < 16 {
                    hyper_rt::futures::sleep(100_000).await.unwrap();
                }
            })
            .unwrap();
    });
    for _ in 0..16 {
        progress.recv_timeout(HANG).unwrap();
    }
    rt.shutdown().unwrap();
    clients.join().unwrap();
    assert_eq!(budget.open(), 0);
    assert_eq!(open(&serving.open()), [0; 4]);
}

/// Do (T-T1-RT-PLACE-8): write to two sockets in one poll, with a session waiting on each, and have the session
/// polled first hold the shard two milliseconds. Expect: the two ready at one time, that of the first; so the
/// second's wait for the first is the second's to tell.
#[test]
fn sessions_one_wait_found_ready_were_ready_together() {
    let path = SocketPath::new("ready");
    let rt = Runtime::start(&config(1, 64)).unwrap();
    let budget = ConnectionBudget::new(2).unwrap();
    let (tell, told) = mpsc::channel();
    let serving = local::serve(&rt, &path, BACKLOG, budget, move |stream: LocalStream| {
        let tell = tell.clone();
        async move {
            let placement = stream.placement().unwrap();
            let mut byte = [0u8; 1];
            // Both are answered once, so both wait when the bytes of the second round come together.
            for _ in 0..2 {
                guarded(stream.readable()).await.unwrap();
                let (ready, taken) = (placement.ready_ns(), now_ns());
                while let Some(1..) = stream.try_read(&mut byte).unwrap() {}
                while now_ns() < taken + 2_000_000 {
                    std::hint::spin_loop();
                }
                tell.send((ready, taken)).unwrap();
            }
        }
    })
    .unwrap();
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let streams = clients
        .block_on(async move {
            let first = guarded(LocalStream::connect(&at)).await.unwrap();
            let second = guarded(LocalStream::connect(&at)).await.unwrap();
            [first, second]
        })
        .unwrap();
    let rounds: Vec<_> = (0..2)
        .map(|_| {
            // Held while both bytes are written, so one wait finds them.
            let (holding, held) = mpsc::channel();
            let (release, released) = mpsc::channel::<()>();
            rt.spawn_on(rt.shard_ids()[0], async move {
                holding.send(()).unwrap();
                released.recv().unwrap();
            })
            .unwrap();
            held.recv_timeout(HANG).unwrap();
            for stream in &streams {
                assert_eq!(
                    stream
                        .try_write_vectored(&[std::io::IoSlice::new(b"?")])
                        .unwrap(),
                    Some(1)
                );
            }
            release.send(()).unwrap();
            [0, 1].map(|_| told.recv_timeout(HANG).unwrap())
        })
        .collect();
    let [(first_ready, first_taken), (second_ready, second_taken)] = rounds[1];
    assert!(first_ready <= first_taken);
    assert_eq!(second_ready, first_ready, "one wait told of both");
    assert!(second_taken >= first_taken + 2_000_000);
    drop(serving);
    rt.shutdown().unwrap();
}

/// Do (T-T1-RT-PLACE-9): in a process of its own, move four sessions to the shard that does not accept, leave the
/// process no descriptor, and connect two clients, each of which the accept finds none for; then close one of the
/// four and connect another. Expect: neither of the two answered (macOS closes a connection whose accept finds no
/// descriptor, Linux keeps it waiting), and the last one answered: the accept loop, which waits for a close after
/// the second, was told of one on another shard.
#[cfg(unix)]
#[test]
fn an_accept_out_of_descriptors_goes_on_once_a_session_closes_on_another_shard() {
    use std::os::fd::AsRawFd as _;
    /// Format: the variable that tells the child it is the run alone.
    const ALONE: &str = "HYPER_RT_PLACEMENT_ALONE";
    if std::env::var_os(ALONE).is_none() {
        let name = "an_accept_out_of_descriptors_goes_on_once_a_session_closes_on_another_shard";
        let run = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1", "--nocapture"])
            .env(ALONE, "1")
            .output()
            .unwrap();
        let told = String::from_utf8_lossy(&run.stderr);
        assert!(run.status.success(), "{told}");
        return;
    }
    let path = SocketPath::new("descriptors");
    let rt = Runtime::start(&config(2, 64)).unwrap();
    let budget = ConnectionBudget::new(8).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let other = rt.shard_ids()[1].0;
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let answered = clients
        .block_on(async move {
            let mut streams = Vec::new();
            for _ in 0..4 {
                let stream = guarded(LocalStream::connect(&at)).await.unwrap();
                assert_eq!(ask(&stream, other).await.shard, other);
                streams.push(stream);
            }
            let sockets = [(); 2].map(|()| {
                let flags = rustix::net::SocketFlags::empty();
                let (family, kind) = (
                    rustix::net::AddressFamily::UNIX,
                    rustix::net::SocketType::STREAM,
                );
                rustix::net::socket_with(family, kind, flags, None).unwrap()
            });
            // The lowest free descriptor is the next one opened; the limit ends below it.
            let next = std::fs::File::open("/dev/null").unwrap().as_raw_fd();
            rustix::process::setrlimit(
                rustix::process::Resource::Nofile,
                rustix::process::Rlimit {
                    current: Some(u64::try_from(next).unwrap()),
                    maximum: rustix::process::getrlimit(rustix::process::Resource::Nofile).maximum,
                },
            )
            .unwrap();
            let served = rustix::net::SocketAddrUnix::new(&at).unwrap();
            for socket in &sockets {
                rustix::net::connect(socket, &served).unwrap();
                let _ = rustix::io::write(socket, &ASK.to_le_bytes());
                rustix::io::ioctl_fionbio(socket, true).unwrap();
            }
            hyper_rt::futures::sleep(50_000_000).await.unwrap();
            for socket in &sockets {
                let early = rustix::io::read(socket, &mut [0u8; 5]);
                assert!(!matches!(early, Ok(1..)), "answered: {early:?}");
            }
            drop(sockets);
            drop(streams.pop());
            let last = guarded(LocalStream::connect(&at)).await.unwrap();
            ask(&last, ASK).await
        })
        .unwrap();
    assert_eq!(answered.served, 1);
    assert!(serving.ended().is_empty(), "the accept loop goes on");
    rt.shutdown().unwrap();
}

/// Do: ask the placement of a runtime that stopped, and of a stream no address accepted. Expect: no shard serves,
/// none is named, a request told of is let go, and a move is refused with the stream.
#[test]
fn a_placement_whose_runtime_stopped_places_nothing() {
    let path = SocketPath::new("gone");
    let rt = Runtime::start(&config(2, 64)).unwrap();
    let budget = ConnectionBudget::new(1).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget, |_: LocalStream| async {}).unwrap();
    let placement = serving.placement();
    assert_eq!(placement.shed_target(), None, "off the runtime's shards");
    placement.record_request(Duration::ZERO);
    rt.shutdown().unwrap();
    drop(serving);
    let aside = SocketPath::new("aside");
    let at = aside.to_path_buf();
    let mut other = LocalRuntime::new(&config(1, 64)).unwrap();
    other
        .block_on(async move {
            let listener = LocalListener::bind(&at, 1).unwrap();
            let stream = guarded(LocalStream::connect(&at)).await.unwrap();
            let _accepted = guarded(listener.accept()).await.unwrap();
            assert_eq!(stream.placement(), None);
            placement.record_request(Duration::ZERO);
            assert_eq!(placement.shed_target(), None);
            let moved = placement.migrate(stream, 7, ShardId(here()), |_, _| async {});
            assert!(matches!(moved, Err((_, 7, RtError::ShardGone { .. }))));
        })
        .unwrap();
}

/// Do (T-T1-RT-PLACE-10): on a four-shard runtime with four open local connections, drive
/// `SocketPlacement::record_served` with saturated work (`work >> wall`) through:
/// (1) steady `open == 4` (sizes and stays on 4 shards),
/// (2) a transient single-window connect/disconnect dip (`open: 4 -> 1 -> 4`),
/// (3) sustained single-connection traffic (`open == 1`), and
/// (4) concurrency returning (`open: 1 -> 4`) under saturation.
/// Expect: (2) never collapses active shards to 1 on a single-window dip, (3) promptly compacts to
/// 1 shard across two consecutive `open == 1` windows, and (4) immediately wakes to probe `>= 2`
/// shards without waiting out exponential `rest`. Completely independent of host CPU load.
#[test]
fn throughput_placement_wakes_on_saturation_and_debounces_connect_ramp() {
    let rt = Runtime::start(&config(SHARDS, 64)).unwrap();
    let path = SocketPath::new("wake-debounce");
    let budget = ConnectionBudget::new(8).unwrap();
    let serving = local::serve(&rt, &path, BACKLOG, budget.clone(), |stream| {
        session::<LocalStream>(stream, 0)
    })
    .unwrap();
    let placement = serving.placement();
    let on = rt.shard_ids()[0];
    let mut clients = LocalRuntime::new(&config(1, 64)).unwrap();
    let at = path.to_path_buf();
    let mut streams = clients
        .block_on(async move {
            let mut streams = Vec::new();
            for _ in 0..4 {
                streams.push(guarded(LocalStream::connect(&at)).await.unwrap());
            }
            streams
        })
        .unwrap();
    until(
        || open(&serving.open()).iter().sum::<u64>() == 4,
        "all four connections counted",
    );

    // Emit `n` saturated `record_served` completions on shard 0 without wall-clock sleeps.
    let emit_saturated = |limit: usize, stop: fn(usize, usize) -> bool| {
        let (tx, rx) = mpsc::channel();
        rt.spawn_on(on, async move {
            let mut counts = Vec::new();
            while counts.len() < limit && !stop(counts.len(), placement.active_shards()) {
                let c = placement.active_shards();
                placement.record_served(Duration::from_secs(1), Duration::ZERO);
                counts.push(c);
                if counts.len() % 32 == 0 {
                    yield_now().await;
                }
            }
            tx.send(counts).unwrap();
        })
        .unwrap();
        rx.recv_timeout(HANG).unwrap()
    };

    // Phase 1: complete cold-start + first full window at `open == 4` so `sized == true`,
    // `prev_open_cap == 4`, and `active_shards() == 4`.
    let _ = emit_saturated(90, |_, _| false);
    assert_eq!(placement.active_shards(), 4, "steady saturated c=4 keeps 4 shards");

    // Phase 2: brief 1-window disconnect/connect dip (`open: 4 -> 1`, 1 window = 5 * ceil(59/4) = 75
    // calls on shard 0). Must NOT collapse active shards to 1.
    let dropped = streams.split_off(1);
    drop(dropped);
    clients.run_until_idle();
    until(
        || open(&serving.open()).iter().sum::<u64>() == 1,
        "dipped to 1 open connection",
    );
    let dip = emit_saturated(75, |_, _| false);
    assert!(
        placement.active_shards() >= 2,
        "brief 1-window connect-ramp dip must not clamp count to 1: active={} dip_tail={:?}",
        placement.active_shards(),
        &dip[dip.len().saturating_sub(20)..]
    );

    // Reconnect back to 4 connections: `open_cap` returns to 4 before a second `open == 1` window.
    let at2 = path.to_path_buf();
    let reconnected = clients
        .block_on(async move {
            let mut more = Vec::new();
            for _ in 0..3 {
                more.push(guarded(LocalStream::connect(&at2)).await.unwrap());
            }
            more
        })
        .unwrap();
    streams.extend(reconnected);
    until(
        || open(&serving.open()).iter().sum::<u64>() == 4,
        "back to 4 open connections",
    );
    let _ = emit_saturated(150, |_, _| false);
    assert!(
        placement.active_shards() >= 2,
        "reconnected c=4 must remain multi-shard without collapsing to 1: active={}",
        placement.active_shards()
    );

    // Phase 3: sustained `open == 1` -> compacts to 1 shard across two consecutive windows and
    // builds `rest` backoff.
    let drop_three = streams.split_off(1);
    drop(drop_three);
    clients.run_until_idle();
    until(
        || open(&serving.open()).iter().sum::<u64>() == 1,
        "down to sustained 1 connection",
    );
    let _ = emit_saturated(2_000, |_, c| c == 1);
    assert_eq!(
        placement.active_shards(),
        1,
        "sustained c=1 must compact back to 1 shard"
    );
    // Drive many windows at `open == 1` so `rest` grows large while strictly staying at 1 shard.
    let rest_c1 = emit_saturated(3_000, |_, _| false);
    assert!(
        rest_c1.iter().all(|&c| c == 1),
        "sustained c=1 must stay strictly on 1 shard: {:?}",
        &rest_c1[..20]
    );

    // Phase 4: concurrency returns (`open: 1 -> 4`) under saturation -> immediately wakes past 1 shard.
    let at3 = path.to_path_buf();
    let restored = clients
        .block_on(async move {
            let mut more = Vec::new();
            for _ in 0..3 {
                more.push(guarded(LocalStream::connect(&at3)).await.unwrap());
            }
            more
        })
        .unwrap();
    streams.extend(restored);
    until(
        || open(&serving.open()).iter().sum::<u64>() == 4,
        "restored 4 open connections",
    );
    let wake = emit_saturated(1_500, |_, c| c >= 2);
    assert!(
        placement.active_shards() >= 2,
        "saturated c=4 after resting c=1 must wake promptly above 1 shard: active={} len={}",
        placement.active_shards(),
        wake.len()
    );

    drop(streams);
    clients.run_until_idle();
    rt.shutdown().unwrap();
}
