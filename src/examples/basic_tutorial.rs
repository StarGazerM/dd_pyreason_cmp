// DD equivalent of PyReason's basic_tutorial_ex.py
//
// PyReason rule:    popular(x) <-1 popular(y), Friends(x,y), owns(y,z), owns(x,z)
// PyReason fact:    popular(Mary)  active at t in [0..2]
//
// Approach: TIME-AS-DATA. PyReason's logical clock t is carried as a regular
// data column. The temporal rule becomes a recursive Datalog query:
//
//   popular(x, t+1) :- popular(y, t), Friends(x,y), owns(y,z), owns(x,z),  t < tmax
//
// DD's own logical timestamp is used only for incremental-update bookkeeping;
// here we insert everything at DD time 0 and read the steady state.

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Iterate, Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_node, Row};

type Person = String;
type PrTime = u32; // PyReason logical clock

fn p(s: &str) -> Person {
    s.to_string()
}

/// Run the dataflow and return the Rows matching PyReason's snapshot format.
pub fn run() -> Vec<Row> {
    let tmax: PrTime = 2;
    let (tx, rx) = channel::<(Person, PrTime, isize)>();

    // Single-worker so all output funnels through one channel.
    // execute_directly blocks until the dataflow is fully drained, so by the
    // time it returns all `tx.send`s are already enqueued in rx.
    timely::execute_directly(move |worker| {
        run_in_worker(worker, tmax, tx.clone());
    });

    let mut rows = Vec::new();
    while let Ok((person, t, mult)) = rx.try_recv() {
        if mult > 0 {
            rows.push(record_node(t, &person, "popular", 1.0, 1.0));
        }
    }
    rows
}

fn run_in_worker<A: timely::communication::Allocate>(
    worker: &mut timely::worker::Worker<A>,
    tmax: PrTime,
    tx: Sender<(Person, PrTime, isize)>,
) {
    let mut probe = Handle::new();

    let (mut friends_in, mut owns_in, mut popular_in) = worker.dataflow::<u32, _, _>(|scope| {
        let (friends_in, friends) = scope.new_collection::<(Person, Person), isize>();
        let (owns_in, owns) = scope.new_collection::<(Person, Person), isize>();
        let (popular_in, pop_seed) = scope.new_collection::<(Person, PrTime), isize>();

        let popular = pop_seed.iterate(|p| {
            let friends = friends.enter(&p.scope());
            let owns = owns.enter(&p.scope());
            let pop_seed = pop_seed.enter(&p.scope());

            let f_by_y = friends.map(|(x, y)| (y, x));
            let p_by_y = p.map(|(y, t)| (y, t));
            let py_fx = p_by_y.join(&f_by_y);

            let o_by_y = owns.map(|(y, z)| (y, z));
            let py_fx_oy = py_fx.join(&o_by_y);

            let xz = py_fx_oy.map(|(_y, ((t, x), z))| ((x, z), t));
            let o_xz = owns.map(|p| (p, ()));
            let derived = xz
                .join(&o_xz)
                .map(|((x, _z), (t, _))| (x, t + 1))
                .filter(move |(_, t)| *t <= tmax);

            p.concat(&pop_seed).concat(&derived).distinct()
        });

        popular
            .consolidate()
            .inspect(move |((person, t), _time, mult)| {
                let _ = tx.send((person.clone(), *t, *mult));
            })
            .probe_with(&mut probe);

        (friends_in, owns_in, popular_in)
    });

    friends_in.insert((p("Justin"), p("Mary")));
    friends_in.insert((p("John"), p("Mary")));
    friends_in.insert((p("John"), p("Justin")));

    owns_in.insert((p("Mary"), p("Cat")));
    owns_in.insert((p("Justin"), p("Cat")));
    owns_in.insert((p("Justin"), p("Dog")));
    owns_in.insert((p("John"), p("Dog")));

    popular_in.insert((p("Mary"), 0));
    popular_in.insert((p("Mary"), 1));
    popular_in.insert((p("Mary"), 2));

    friends_in.advance_to(1);
    friends_in.flush();
    owns_in.advance_to(1);
    owns_in.flush();
    popular_in.advance_to(1);
    popular_in.flush();

    worker.step_while(|| probe.less_than(friends_in.time()));
}

