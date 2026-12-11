//! A stream looks for its client's next request by reading itself (`TcpStream::look`), where its shard would look
//! for it through its driver (docs/runtime.md §3.4): only for the client the shard serves alone, once an answer,
//! for no longer than a look may last, and behind whatever else wants the shard. One test, for the shards awake are
//! the process's and a look of another test's would end this one's.

// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc
)]

use std::cell::Cell;
use std::io::{Read as _, Write as _};
use std::rc::Rc;
use std::sync::mpsc::{Sender, channel};
use std::time::Duration;

use hyper_rt::RtError;
use hyper_rt::runtime::{Runtime, RuntimeConfig, WakeTracking};
use hyper_rt::tcp::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

/// Hang guard: the test fails rather than hangs.
const HANG: Duration = Duration::from_secs(30);
/// Shape: how many times a look may be cut short by a busy host before the test calls it one that never finds.
const TRIES: u32 = 10_000;
/// Shape: asks in vain before the one that finds.
const VAIN: u32 = 3;

/// What one look did: the asks it made, and what it found.
type Looked = (u32, Option<u32>);

fn config() -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 16,
        timers_per_shard: 16,
        interests_per_shard: 16,
        ring_entries: 16,
        step_budget_ns: 1_000_000,
        timer_tick_ns: 100_000,
        batch: 16,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: Some(WakeTracking {
            prior_ns: 10_000,
            shift: 4,
            idle_ratio: 1,
        }),
        latency_objective_ns: None,
    }
}

/// Answers one request of `stream`'s client, which a read of it counts as the client's activity.
async fn serve(stream: &TcpStream) {
    let mut byte = [0u8; 1];
    assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
    stream.write_all(&byte).await.unwrap();
}

/// Looks at `stream` with a read that finds its `on`th ask.
async fn look(stream: &TcpStream, on: u32) -> Looked {
    let asks = Cell::new(0u32);
    let found = stream
        .look(|| {
            asks.set(asks.get() + 1);
            Ok((asks.get() == on).then(|| asks.get()))
        })
        .await
        .unwrap();
    (asks.get(), found)
}

/// Whether a look at `stream`, each behind a fresh answer, comes to do what `wanted` says.
async fn comes_to(stream: &TcpStream, on: u32, wanted: impl Fn(Looked) -> bool) -> bool {
    for _ in 0..TRIES {
        serve(stream).await;
        if wanted(look(stream, on).await) {
            return true;
        }
    }
    false
}

/// Whether a look found what its last ask did, after [`VAIN`] that found nothing.
fn finds((asks, found): Looked) -> bool {
    (asks, found) == (VAIN + 1, Some(VAIN + 1))
}

/// Behind one answer, looks that find at once until looking has earned all it may, then one that runs out: the next
/// asks nothing, though looking pays still. A busy host may cut a look short, and the whole is tried again.
async fn looks_once_an_answer(one: &TcpStream) {
    for _ in 0..TRIES {
        serve(one).await;
        let mut paid = true;
        for _ in 0..VAIN {
            paid &= look(one, 1).await == (1, Some(1));
        }
        let (asks, found) = look(one, u32::MAX).await;
        if paid && asks > 0 && found.is_none() {
            assert_eq!(look(one, 1).await.0, 0, "looked again behind one answer");
            return;
        }
    }
    panic!("never looked in vain");
}

/// A look lets a task listed beside it run before it asks.
async fn lets_others_go_first(one: &TcpStream) {
    let ran = Rc::new(Cell::new(false));
    for _ in 0..TRIES {
        serve(one).await;
        ran.set(false);
        let runs = Rc::clone(&ran);
        hyper_rt::futures::spawn_detached(async move { runs.set(true) }).unwrap();
        if let Some(ran_first) = one.look(|| Ok(Some(ran.get()))).await.unwrap() {
            assert!(ran_first, "asked before the task beside it ran");
            return;
        }
    }
    panic!("never looked with a task beside it");
}

/// A look whose read is refused ends with the refusal.
async fn tells_a_refusal(one: &TcpStream) {
    let refusal = || RtError::DriverRefused {
        call: "read",
        code: None,
    };
    for _ in 0..TRIES {
        serve(one).await;
        match one.look(|| Err::<Option<()>, _>(refusal())).await {
            Ok(looked) => assert_eq!(looked, None),
            Err(error) => return assert_eq!(error, refusal()),
        }
    }
    panic!("never looked with a read refused");
}

/// The checks, on the shard that serves: it tells the address it listens on, and that all of them held.
async fn checks(told: Sender<SocketAddr>, held: Sender<()>) {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 2).unwrap();
    told.send(listener.local_addr().unwrap()).unwrap();
    let one = listener.accept().await.unwrap();
    let other = listener.accept().await.unwrap();

    assert!(comes_to(&one, VAIN + 1, finds).await, "never found");
    looks_once_an_answer(&one).await;

    assert!(comes_to(&one, VAIN + 1, finds).await, "never found again");
    for _ in 0..16 {
        serve(&one).await;
        serve(&other).await;
        assert_eq!(look(&other, 1).await.0, 0, "looked over another client");
    }
    lets_others_go_first(&one).await;
    tells_a_refusal(&one).await;
    held.send(()).unwrap();
}

/// Do: serve one client request by request, looking at its stream after each answer with a read that finds its
/// fourth ask, then one that never finds; look twice behind one answer; have another client ask in between; look
/// with another task of the shard's waiting to run; and look with a read the system refuses. Expect: the look finds
/// what its fourth ask did, and one that never finds ends by itself; a second look behind the same answer asks
/// nothing, nor one behind another client's request; the other task runs before the look ends; and the refusal is
/// the look's.
#[test]
fn a_stream_looks_for_the_one_client_its_shard_serves_and_no_longer_than_pays() {
    let rt = Runtime::start(&config()).unwrap();
    let (told, address) = channel();
    let (held, finished) = channel();
    rt.spawn_on(rt.shard_ids()[0], async move {
        hyper_rt::futures::spawn_detached(checks(told, held)).unwrap();
    })
    .unwrap();

    let address = address.recv_timeout(HANG).unwrap();
    let clients: Vec<_> = (0..2)
        .map(|_| {
            let client = std::net::TcpStream::connect(address).unwrap();
            client.set_nodelay(true).unwrap();
            client
        })
        .collect();
    // Each asks again as soon as it is answered, until the shard closes its end.
    let asking: Vec<_> = clients
        .into_iter()
        .map(|mut client| {
            std::thread::spawn(move || {
                let mut back = [0u8; 1];
                while client.write_all(&[7]).is_ok() && matches!(client.read(&mut back), Ok(1)) {}
            })
        })
        .collect();
    finished
        .recv_timeout(HANG)
        .expect("the shard's checks held");
    rt.shutdown().unwrap();
    for client in asking {
        client.join().unwrap();
    }
}
