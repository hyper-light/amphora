use super::*;
use line::{Reservation, Room, TaskTurn, Turn};
use loom::thread;
use std::sync::atomic::Ordering;
use std::task::{Poll, Wake, Waker};

/// A deadline no test's clock reaches, and one a test's clock passes.
const FAR: Instant = Instant(u64::MAX);
const SOON: Instant = Instant(1);
/// The bytes of a call in these queues, and of the largest record a group needs, with its envelope.
const CALL: usize = 10;
const RECORD: usize = 2;

/// `model` on every interleaving: all of them (none), or those of at most `preemptions` of one
/// thread by another where all of them are too many to run.
///
/// Prints how many it ran (`--nocapture`), so that a model that ran none is seen.
fn every(preemptions: Option<usize>, model: impl Fn() + Send + Sync + 'static) {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = std::sync::Arc::clone(&ran);
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = preemptions;
    builder.check(move || {
        count.fetch_add(1, Ordering::Relaxed);
        model();
    });
    println!("{} interleavings", ran.load(Ordering::Relaxed));
}
/// A queue of a hundred bytes, fifty of them the calls', that holds `commands` inputs.
fn queue(commands: usize) -> Arc<Room> {
    Room::new(100, 50, 100 - RECORD, commands)
}
/// Until `calls` wait in line.
fn in_line(room: &Arc<Room>, calls: usize) {
    while room.line.waiting.load(Ordering::SeqCst) < calls {
        thread::yield_now();
    }
}
/// What a call comes away with: its place, and its turn if it stood in line.
type Placed<'a> = Result<(Reservation, Option<Turn<'a>>), Refusal>;
/// A call of `CALL` bytes on a thread, waiting for its place until `until`, handed to `then`.
fn call<T: 'static>(
    room: &Arc<Room>,
    until: Instant,
    then: impl FnOnce(Placed<'_>) -> T + 'static,
) -> thread::JoinHandle<T> {
    let room = Arc::clone(room);
    thread::spawn(move || then(Room::place_by(&room, CALL, until)))
}
/// A session's task, which runs again only as it is woken.
struct Task(Arc<Bell>);
impl Wake for Task {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.ring();
    }
}
/// A task's call of `CALL` bytes: it looks, and looks again at each wake, until it has its place, which
/// `sent` is told of before it leaves the line, or why it has none. It gives up where `gives_up` says
/// so as it would wait: its client went.
fn task(
    room: &Arc<Room>,
    until: Instant,
    gives_up: impl Fn() -> bool + 'static,
    sent: impl FnOnce() + 'static,
) -> thread::JoinHandle<Option<Result<(), Refusal>>> {
    let room = Arc::clone(room);
    thread::spawn(move || looks(&room, until, gives_up, sent))
}
/// What [`task`]'s thread does.
fn looks(
    room: &Arc<Room>,
    until: Instant,
    gives_up: impl Fn() -> bool,
    sent: impl FnOnce(),
) -> Option<Result<(), Refusal>> {
    let bell = Bell::new();
    let waker = Waker::from(std::sync::Arc::new(Task(Arc::clone(&bell))));
    let mut turn: Option<TaskTurn> = None;
    loop {
        match Room::poll_call(room, &mut turn, CALL, until, Instant::now(), &waker) {
            Poll::Ready(Ok(place)) => {
                sent();
                drop(turn);
                drop(place);
                return Some(Ok(()));
            }
            Poll::Ready(Err(refusal)) => return Some(Err(refusal)),
            Poll::Pending if gives_up() => return None,
            // Its waker alone wakes it: the model's clock, which wakes whatever waits with a time,
            // never ends this.
            Poll::Pending => while !bell.wait(Duration::from_nanos(u64::MAX)).unwrap() {},
        }
    }
}
fn stays() -> bool {
    false
}

/// The queue holds nothing and nothing waits for it.
fn holds_nothing(room: &Arc<Room>) {
    for (what, held) in [
        ("bytes", &room.admitted),
        ("calls' bytes", &room.called),
        ("bytes charged", &room.charged),
        ("inputs", &room.commands),
        ("records", &room.records),
        ("calls in line", &room.line.waiting),
    ] {
        assert_eq!(held.load(Ordering::SeqCst), 0, "{what}");
    }
}

/// T-QB.1.19 (replication.md, "Decision (W47C)"): no wake of a session's task is lost. Do: while the one
/// place calls may take is held, a task's call comes as it is given back; or as the bounds are learned
/// again with room for one more. Expect: the call admitted on every interleaving.
#[test]
fn w47c_room_that_comes_reaches_the_task_that_waits_for_it() {
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = task(&room, FAR, stays, || ());
        drop(held);
        assert_eq!(waited.join().unwrap(), Some(Ok(())));
        holds_nothing(&room);
    });
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = task(&room, FAR, stays, || ());
        room.command_bound.store(3, Ordering::SeqCst);
        room.line.room_came();
        assert_eq!(waited.join().unwrap(), Some(Ok(())));
        drop(held);
        holds_nothing(&room);
    });
}

/// T-QB.1.19 (replication.md, "Decision (W47C)"): tasks and threads stand in one line. Do: with the one
/// place held, a task's call stands in line, then a thread's; and the other way about; the place is
/// given back. Expect: the first in line admitted and sent first, on every interleaving, and none
/// left.
#[test]
fn w47c_a_task_and_a_thread_are_admitted_in_the_order_they_came() {
    for task_first in [true, false] {
        every(Some(3), move || {
            let room = queue(2);
            let held = Room::place(&room, CALL, true).unwrap();
            let order = Arc::new(Mutex::new(Vec::new()));
            let sends = |who: &'static str| {
                let order = Arc::clone(&order);
                move || order.lock().unwrap().push(who)
            };
            let threads = |sent: Box<dyn FnOnce()>| {
                call(&room, FAR, move |placed| {
                    let (place, turn) = placed.unwrap();
                    sent();
                    drop(turn);
                    drop(place);
                })
            };
            if task_first {
                let first = task(&room, FAR, stays, sends("task"));
                in_line(&room, 1);
                let second = threads(Box::new(sends("thread")));
                drop(held);
                assert_eq!(first.join().unwrap(), Some(Ok(())));
                second.join().unwrap();
                assert_eq!(*order.lock().unwrap(), ["task", "thread"]);
            } else {
                let first = threads(Box::new(sends("thread")));
                in_line(&room, 1);
                let second = task(&room, FAR, stays, sends("task"));
                drop(held);
                first.join().unwrap();
                assert_eq!(second.join().unwrap(), Some(Ok(())));
                assert_eq!(*order.lock().unwrap(), ["thread", "task"]);
            }
            holds_nothing(&room);
        });
    }
}

/// T-QB.1.19 (replication.md, "Decision (W47C)"): a task whose client goes while it waits leaves the
/// line, and the wake it took with it. Do: with the one place held, a task's call in line whose client
/// goes as it waits, and a call behind it, as the place is given back. Expect: the one behind admitted
/// on every interleaving, whether the place came before the first went or after.
#[test]
fn w47c_a_task_that_goes_leaves_its_wake_to_the_next() {
    every(Some(3), || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let goes = task(&room, FAR, || true, || ());
        let behind = task(&room, FAR, stays, || ());
        drop(held);
        assert!(matches!(goes.join().unwrap(), None | Some(Ok(()))));
        assert_eq!(behind.join().unwrap(), Some(Ok(())));
        holds_nothing(&room);
    });
}

/// T-QB.1.19 (replication.md, "Decision (W47C)"): the owner's tick ends a task's wait at its deadline,
/// and the owner's end ends it at any time. Do: with the one place held and kept, a task's call as the
/// clock passes its deadline, the owner ticking on as it does; or as the owner ends, once. Expect:
/// `Full` at the inputs' bound; the owner's reason; nothing held after.
#[test]
fn w47c_a_deadline_and_the_owners_end_reach_a_task_that_waits() {
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let ended = Arc::new(loom::sync::atomic::AtomicBool::new(false));
        let waited = {
            let (room, ended) = (Arc::clone(&room), Arc::clone(&ended));
            thread::spawn(move || {
                let refused = looks(&room, SOON, stays, || ());
                ended.store(true, Ordering::SeqCst);
                refused
            })
        };
        CLOCK.pass(1);
        while !ended.load(Ordering::SeqCst) {
            room.line.overdue(Instant::now());
            thread::yield_now();
        }
        assert_eq!(
            waited.join().unwrap(),
            Some(Err(Refusal::Full { limit: 2 }))
        );
        drop(held);
        holds_nothing(&room);
    });
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = task(&room, FAR, stays, || ());
        room.line.end(&reason());
        assert_eq!(waited.join().unwrap(), Some(Err(reason())));
        drop(held);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: no wake is lost and nothing is left held. Do: while the one place calls may take is
/// held, a call comes as it is given back. Expect: the call admitted on every interleaving.
#[test]
fn t_qb_1_19_a_place_given_back_reaches_the_call_that_waits_for_it() {
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = call(&room, FAR, |place| place.map(drop));
        drop(held);
        assert_eq!(waited.join().unwrap(), Ok(()));
        holds_nothing(&room);
    });
}

/// T-QB.1.19: bytes given back as the owner's hold ends reach the call that waits for them, not the
/// place alone its taking gave back. Do: a call holds the calls' bytes; the owner takes it from the
/// channel, then is done with it; another call comes. Expect: the other admitted.
#[test]
fn t_qb_1_19_bytes_given_back_reach_the_call_that_waits_for_them() {
    every(None, || {
        let room = Room::new(100, CALL + CALL / 2, 100 - RECORD, 3);
        let mut held = Room::place(&room, CALL, true).unwrap();
        let waited = call(&room, FAR, |place| place.map(drop));
        held.taken();
        drop(held);
        assert_eq!(waited.join().unwrap(), Ok(()));
        holds_nothing(&room);
    });
}

/// T-QB.1.19: the bounds learned again reach the call they make room for. Do: with the one place
/// taken and kept, a call comes as the owner learns a bound of one input more. Expect: the call
/// admitted, the kept place still held.
#[test]
fn t_qb_1_19_bounds_learned_again_reach_the_call_they_make_room_for() {
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = call(&room, FAR, |place| place.map(drop));
        room.command_bound.store(3, Ordering::SeqCst);
        room.line.room_came();
        assert_eq!(waited.join().unwrap(), Ok(()));
        drop(held);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: first come, first served, one place for one call at a time. Do: with the one place
/// held, a call stands in line, then another behind it; the place is given back. Expect: the first
/// admitted first, never both at once, and none left.
#[test]
fn t_qb_1_19_the_first_in_line_is_the_first_admitted_and_no_place_is_taken_twice() {
    every(Some(3), || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let (order, holding) = (
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(loom::sync::atomic::AtomicUsize::new(0)),
        );
        let admit = |id: usize| {
            let (order, holding) = (Arc::clone(&order), Arc::clone(&holding));
            move |placed: Placed<'_>| {
                let placed = placed.unwrap();
                assert_eq!(
                    holding.fetch_add(1, Ordering::SeqCst),
                    0,
                    "two hold one place"
                );
                order.lock().unwrap().push(id);
                holding.fetch_sub(1, Ordering::SeqCst);
                drop(placed);
            }
        };
        let first = call(&room, FAR, admit(1));
        in_line(&room, 1);
        let second = call(&room, FAR, admit(2));
        in_line(&room, 2);
        drop(held);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: a call that comes while another stands in line goes behind it, the room free or not. Do:
/// with the one place held and a call in line, another comes as the place is given back. Expect: the
/// one in line admitted first.
#[test]
fn t_qb_1_19_a_call_that_comes_does_not_go_before_one_in_line() {
    every(Some(3), || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let admit = |id: usize| {
            let order = Arc::clone(&order);
            move |placed: Placed<'_>| {
                let placed = placed.unwrap();
                order.lock().unwrap().push(id);
                drop(placed);
            }
        };
        let first = call(&room, FAR, admit(1));
        in_line(&room, 1);
        let second = call(&room, FAR, admit(2));
        drop(held);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: calls come to the owner in the order they stood in line, however close their places
/// come together. Do: two calls in line behind two held places, both given back at once; each, its
/// place in hand, sends as its turn is still its own. Expect: the first sent first.
#[test]
fn t_qb_1_19_calls_are_sent_in_the_order_they_stood_in_line() {
    every(Some(3), || {
        let room = queue(3);
        let held = [
            Room::place(&room, CALL, true).unwrap(),
            Room::place(&room, CALL, true).unwrap(),
        ];
        let sent = Arc::new(Mutex::new(Vec::new()));
        let send = |id: usize| {
            let sent = Arc::clone(&sent);
            move |placed: Placed<'_>| {
                let (place, turn) = placed.unwrap();
                sent.lock().unwrap().push(id);
                drop(turn);
                drop(place);
            }
        };
        let first = call(&room, FAR, send(1));
        in_line(&room, 1);
        let second = call(&room, FAR, send(2));
        in_line(&room, 2);
        drop(held);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(*sent.lock().unwrap(), vec![1, 2]);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: two places given back reach two calls in line, though one event may ring the first
/// alone. Do: two calls wait behind two held places; both are given back at once. Expect: both
/// admitted.
#[test]
fn t_qb_1_19_two_places_given_back_at_once_reach_both_calls_in_line() {
    every(Some(3), || {
        let room = queue(3);
        let held = [
            Room::place(&room, CALL, true).unwrap(),
            Room::place(&room, CALL, true).unwrap(),
        ];
        let waited = [
            call(&room, FAR, |place| place.map(drop)),
            call(&room, FAR, |place| place.map(drop)),
        ];
        drop(held);
        for waited in waited {
            assert_eq!(waited.join().unwrap(), Ok(()));
        }
        holds_nothing(&room);
    });
}

/// T-QB.1.19: a deadline always ends the wait, and with `Full`, holding nothing. Do: with the one
/// place held throughout, a call whose deadline passes as it comes, or while it waits. Expect: `Full`
/// at the inputs' bound.
#[test]
fn t_qb_1_19_a_deadline_ends_the_wait_with_full() {
    every(None, || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = call(&room, SOON, |place| place.map(drop));
        CLOCK.pass(1);
        assert_eq!(waited.join().unwrap(), Err(Refusal::Full { limit: 2 }));
        drop(held);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: a deadline that passes as the room comes answers its call one way, and the call behind
/// it has the room either way. Do: a call whose deadline passes, and one behind it, as the place is
/// given back. Expect: the first admitted or `Full`, the second admitted.
#[test]
fn t_qb_1_19_a_deadline_beside_a_give_back_leaves_the_next_call_its_room() {
    every(Some(2), || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let first = call(&room, SOON, |place| place.map(drop));
        in_line(&room, 1);
        let second = call(&room, FAR, |place| place.map(drop));
        let timer = thread::spawn(|| CLOCK.pass(1));
        drop(held);
        let answered = first.join().unwrap();
        assert!(
            matches!(answered, Ok(()) | Err(Refusal::Full { .. })),
            "{answered:?}"
        );
        assert_eq!(second.join().unwrap(), Ok(()));
        timer.join().unwrap();
        holds_nothing(&room);
    });
}

/// T-QB.1.19: an owner's end wakes every call in line, with its reason, and each that joins after.
/// Do: two calls wait, or come, as the owner ends; then one more. Expect: each refused with the
/// owner's reason or, where the place was free, admitted; none waits on.
#[test]
fn t_qb_1_19_the_owners_end_wakes_every_call_in_line() {
    every(Some(3), || {
        let room = queue(2);
        let held = Room::place(&room, CALL, true).unwrap();
        let waited = [
            call(&room, FAR, |place| place.map(drop)),
            call(&room, FAR, |place| place.map(drop)),
        ];
        let reason = Refusal::Fenced("ended".into());
        room.line.end(&reason);
        for waited in waited {
            assert_eq!(waited.join().unwrap(), Err(reason.clone()));
        }
        assert_eq!(
            Room::place_by(&room, CALL, FAR).map(drop),
            Err(reason.clone())
        );
        drop(held);
        holds_nothing(&room);
    });
}

/// T-QB.1.19: a wire record finds its place and its bytes whatever the calls do, so none of them
/// starves it. Do: calls fill the queue's places and bytes but a wire record's, one of them in line;
/// a record comes as a place is given back. Expect: the record admitted at once, always; the calls
/// after it.
#[test]
fn t_qb_1_19_a_record_is_admitted_at_once_whatever_the_calls_do() {
    every(Some(3), || {
        // Fifty bytes are the calls', and two inputs, of which a call takes one.
        let room = Room::new(50 + RECORD, 50, 50, 2);
        let held = Room::place(&room, 50, true).unwrap();
        let waited = call(&room, FAR, |place| place.map(drop));
        let record = {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::place(&room, RECORD, false).map(drop))
        };
        drop(held);
        assert_eq!(record.join().unwrap(), Ok(()));
        assert_eq!(waited.join().unwrap(), Ok(()));
        holds_nothing(&room);
    });
}

/// T-QB.1.19 (caac3f19's hole): the largest call a queue holds alone, held or coming, never refuses
/// the record that finds a leader, and waits for a call held before it. Do: a small call held; the
/// largest comes, and a record, as the small one is given back. Expect: the record admitted at once
/// on every interleaving, the call admitted, and nothing left.
#[test]
fn t_qb_1_19_the_largest_call_never_refuses_the_record_that_finds_a_leader() {
    every(Some(3), || {
        let room = queue(3);
        let held = Room::place(&room, 5, true).unwrap();
        let largest = {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::place_by(&room, 100 - RECORD, FAR).map(drop))
        };
        let record = {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::place(&room, RECORD, false).map(drop))
        };
        drop(held);
        assert_eq!(record.join().unwrap(), Ok(()));
        assert_eq!(largest.join().unwrap(), Ok(()));
        holds_nothing(&room);
    });
}

/// T-QB.1.19: a place granted while the budget's room went is given back, and the call waits for the
/// budget again, admitted only with its charge. Do: the one place held, a write charged five bytes of
/// a budget of five; another holder takes the five and lets them go, as the place is given back.
/// Expect: the write admitted, both its charge and its place held, and nothing after.
#[test]
fn t_qb_1_19_a_granted_place_whose_budget_room_went_waits_for_it_again() {
    every(Some(3), || {
        let budget = memory::Budget::of(5);
        let room = queue(2);
        let held = Room::place(&room, 5, true).unwrap();
        let write = {
            let (room, budget) = (Arc::clone(&room), budget.clone());
            thread::spawn(move || {
                let placed = Room::submit_by(&room, 5, FAR).unwrap();
                assert_eq!(room.charged.load(Ordering::SeqCst), 5, "admitted uncharged");
                assert_eq!(budget.held(), 5, "admitted without its charge");
                drop(placed);
            })
        };
        let other = {
            let budget = budget.clone();
            thread::spawn(move || drop(budget.take(memory::Use::Queues, 5)))
        };
        drop(held);
        write.join().unwrap();
        other.join().unwrap();
        holds_nothing(&room);
        assert_eq!(budget.held(), 0);
    });
}

/// T-QB.1.19: the same, the room never given back: `Full` at the deadline, the place left to the call
/// in line behind. Do: the one place held, a write of five bytes; another holder takes the budget's
/// five for good; the place is given back, then the write's deadline passes. Expect: the write
/// admitted before the other took it, or `Full`; its place never held without its charge; a call
/// behind it admitted.
#[test]
fn t_qb_1_19_a_granted_place_whose_budget_room_never_comes_is_full_at_its_deadline() {
    every(Some(2), || {
        let budget = memory::Budget::of(5);
        let room = queue(2);
        let held = Room::place(&room, 5, true).unwrap();
        let write = {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::submit_by(&room, 5, SOON).map(drop))
        };
        let other = {
            let budget = budget.clone();
            thread::spawn(move || budget.take(memory::Use::Queues, 5).ok())
        };
        drop(held);
        CLOCK.pass(1);
        let answered = write.join().unwrap();
        assert!(
            matches!(answered, Ok(()) | Err(Refusal::Full { .. })),
            "{answered:?}"
        );
        assert_eq!(Room::place_by(&room, CALL, FAR).map(drop), Ok(()));
        drop(other.join().unwrap());
        holds_nothing(&room);
        assert_eq!(budget.held(), 0);
    });
}

/// T-QB.1.19: writes that need both the budget's only room and the queue's only place never hold one
/// and wait for the other for good. Do: two writes at once, each needing all of both. Expect: both
/// admitted, one after the other.
#[test]
fn t_qb_1_19_two_writes_that_need_all_the_room_are_both_admitted() {
    every(Some(3), || {
        let budget = memory::Budget::of(5);
        let room = queue(2);
        let write = || {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::submit_by(&room, 5, FAR).map(drop))
        };
        let writes = [write(), write()];
        for write in writes {
            assert_eq!(write.join().unwrap(), Ok(()));
        }
        holds_nothing(&room);
        assert_eq!(budget.held(), 0);
    });
}

/// T-QB.1.19: an owner's end reaches a call that waits for the memory budget, as it reaches those in
/// line, and takes nothing from the budget. Do: the budget's all held by another holder, and kept, a
/// write comes and waits for its room as the owner ends. Expect: the write refused with the owner's
/// reason on every interleaving, nothing held after but the other's.
#[test]
fn t_qb_1_19_the_owners_end_reaches_a_call_that_waits_for_the_budget() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let room = queue(2);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let write = {
            let room = Arc::clone(&room);
            thread::spawn(move || Room::submit_by(&room, 5, FAR).map(drop))
        };
        room.line.end(&reason());
        assert_eq!(write.join().unwrap(), Err(reason()));
        holds_nothing(&room);
        assert_eq!((budget.held(), budget.waiting()), (5, 0));
        assert_eq!(room.line.ending.waits(), 0);
        drop(other);
        assert_eq!(budget.held(), 0);
    });
}

/// T-MB.1.5: the budget's wait alone (the five below). Do: a holder that finds no room waits for an
/// owner's work; what it waits for is given back, or the owner ends, or both, or its deadline passes,
/// as it looks. Expect: the holder charged where the bytes came and the owner stood, refused with the
/// owner's reason where it ended, `Full` at its deadline, answered on every interleaving, nothing
/// charged where refused; none counted waiting after.
#[test]
fn t_mb_1_5_bytes_given_back_reach_a_holder_that_waits() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let waited = waits(&budget, Arc::new(memory::Ending::new()));
        drop(other);
        assert_eq!(waited.join().unwrap(), Ok(5));
        ended_holding_nothing(&budget);
    });
}
#[test]
fn t_mb_1_5_an_owners_end_reaches_a_holder_that_waits() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let owner = Arc::new(memory::Ending::new());
        let waited = waits(&budget, Arc::clone(&owner));
        owner.end(&reason());
        assert_eq!(waited.join().unwrap(), Err(reason()));
        assert_eq!(owner.waits(), 0);
        drop(other);
        ended_holding_nothing(&budget);
    });
}
#[test]
fn t_mb_1_5_bytes_given_back_beside_the_end_are_charged_or_not_never_held_by_a_refusal() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let owner = Arc::new(memory::Ending::new());
        let waited = waits(&budget, Arc::clone(&owner));
        let ender = {
            let owner = Arc::clone(&owner);
            thread::spawn(move || owner.end(&reason()))
        };
        drop(other);
        match waited.join().unwrap() {
            Ok(5) => {}
            answered => assert_eq!(answered, Err(reason())),
        }
        ender.join().unwrap();
        assert_eq!(owner.waits(), 0);
        ended_holding_nothing(&budget);
    });
}
/// Two owners' holders on one budget: one owner's end takes no other's wait, and a give-back wakes the
/// other.
#[test]
fn t_mb_1_5_an_owners_end_ends_no_other_owners_wait() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let (ended, stands) = (
            Arc::new(memory::Ending::new()),
            Arc::new(memory::Ending::new()),
        );
        let first = waits(&budget, Arc::clone(&ended));
        let second = waits(&budget, Arc::clone(&stands));
        ended.end(&reason());
        assert_eq!(first.join().unwrap(), Err(reason()));
        drop(other);
        assert_eq!(second.join().unwrap(), Ok(5));
        assert_eq!((ended.waits(), stands.waits()), (0, 0));
        ended_holding_nothing(&budget);
    });
}
/// A deadline beside the end: the holder is answered one way, `Full` or the reason; a wait that begins
/// after the end is refused at once.
#[test]
fn t_mb_1_5_a_deadline_beside_the_end_is_answered_and_a_wait_after_it_is_refused_at_once() {
    every(None, || {
        let budget = memory::Budget::of(5);
        let other = budget.take(memory::Use::Queues, 5).unwrap();
        let owner = Arc::new(memory::Ending::new());
        let waited = {
            let (budget, owner) = (budget.clone(), Arc::clone(&owner));
            thread::spawn(move || {
                budget
                    .take_until(memory::Use::Queues, 5, SOON, &owner, || {})
                    .map(|charge| charge.bytes())
            })
        };
        let timer = thread::spawn(|| CLOCK.pass(1));
        owner.end(&reason());
        let answered = waited.join().unwrap();
        assert!(
            matches!(&answered, Err(Refusal::Full { .. })) || answered == Err(reason()),
            "{answered:?}"
        );
        assert_eq!(
            budget
                .take_until(memory::Use::Queues, 5, FAR, &owner, || {})
                .map(|charge| charge.bytes()),
            Err(reason())
        );
        timer.join().unwrap();
        assert_eq!((budget.held(), budget.waiting(), owner.waits()), (5, 0, 0));
        drop(other);
        ended_holding_nothing(&budget);
    });
}
fn reason() -> Refusal {
    Refusal::Fenced("ended".into())
}
/// A holder of five bytes of `budget`, its wait for `owner`'s work, on a thread: the bytes charged,
/// given back as it returns, or why not.
fn waits(
    budget: &memory::Budget,
    owner: Arc<memory::Ending>,
) -> thread::JoinHandle<Result<u64, Refusal>> {
    let budget = budget.clone();
    thread::spawn(move || {
        budget
            .take_until(memory::Use::Queues, 5, FAR, &owner, || {})
            .map(|charge| charge.bytes())
    })
}
/// Nothing is charged on `budget` and none waits for it.
fn ended_holding_nothing(budget: &memory::Budget) {
    assert_eq!((budget.held(), budget.waiting()), (0, 0));
}

/// T-QB.1.19 (replication.md, "Decision (W47A)"): a record that waits is seen at every look an apply
/// takes, and none is counted once it is begun or gone. Do: one link queues its record and another
/// gives its place up unsent, as a call comes and goes; the owner meanwhile looks, takes what has come
/// and puts it behind what it holds, and looks again; then it begins the record. Expect: at each look
/// all that is queued or put behind is counted and nothing that never came, the call never; at the
/// end nothing is.
#[test]
fn w47a_a_record_that_waits_is_counted_until_it_is_begun() {
    every(Some(3), || {
        let room = queue(4);
        assert!(Room::place(&room, 1_000, false).is_err());
        assert_eq!(
            room.records.load(Ordering::Acquire),
            0,
            "refused, yet counted"
        );
        let queued = Arc::new(Mutex::new(Vec::new()));
        let sends = {
            let (room, queued) = (Arc::clone(&room), Arc::clone(&queued));
            thread::spawn(move || {
                let place = Room::place(&room, RECORD, false).unwrap();
                queued.lock().unwrap().push(place);
            })
        };
        let gives_up = {
            let room = Arc::clone(&room);
            thread::spawn(move || {
                drop(Room::place(&room, RECORD, false).unwrap());
                drop(Room::place(&room, CALL, true).unwrap());
            })
        };
        let mut behind: Vec<Reservation> = Vec::new();
        for _ in 0..2 {
            let mut came = queued.lock().unwrap();
            let counted = room.records.load(Ordering::Acquire);
            let waits = came.len() + behind.len();
            assert!((waits..=2).contains(&counted), "{counted} of {waits}");
            for mut record in came.drain(..) {
                record.taken();
                behind.push(record);
            }
        }
        sends.join().unwrap();
        gives_up.join().unwrap();
        behind.append(&mut queued.lock().unwrap());
        assert_eq!(room.records.load(Ordering::Acquire), 1);
        let mut record = behind.pop().unwrap();
        record.taken();
        record.begun();
        assert_eq!(room.records.load(Ordering::Acquire), 0);
        drop(record);
        holds_nothing(&room);
    });
}
