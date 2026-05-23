//! DD port of load_rules_facts_from_file/load_rules_facts_from_file_ex.py.
//!
//! Rules:
//!   under_department(X, Y) <-0 enroll(X, Z), in_department(Z, Y)     [infer_edges=True]
//!   eligible(X)            <-1 under_department(X, Y), scholarship(Y)
//!
//! Facts (t in [0,2]):
//!   scholarship(math_dept)
//!   in_department(math, math_dept)
//!   in_department(cs, cs_dept)
//!
//! Static graph attrs: enroll(alice,math), enroll(bob,math), enroll(mary,cs).
//!
//! Non-persistent mode: at every t in [0,2], in_department + scholarship
//! re-fire as facts, rule 1 re-derives under_department, rule 2 derives
//! eligible at t+1.

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_edge, record_node, Row};

type S = String;
type T = u32;

fn s(x: &str) -> S {
    x.to_string()
}

pub fn run() -> Vec<Row> {
    let tmax: T = 2;
    let (tx, rx) = channel::<Row>();
    timely::execute_directly(move |worker| {
        run_in_worker(worker, tmax, tx.clone());
    });
    rx.iter().collect()
}

fn run_in_worker<A: timely::communication::Allocate>(
    worker: &mut timely::worker::Worker<A>,
    tmax: T,
    tx: Sender<Row>,
) {
    let mut probe = Handle::new();

    let (mut enroll_in, mut in_dept_in, mut schol_in) = worker.dataflow::<u32, _, _>(|scope| {
        // enroll(X, Z) -- static; we model as (X, Z) edges.
        let (enroll_in, enroll) = scope.new_collection::<(S, S), isize>();
        // in_department(Z, Y) -- timed fact, ((Z, Y), t)
        let (in_dept_in, in_dept) = scope.new_collection::<((S, S), T), isize>();
        // scholarship(Y) -- timed fact, (Y, t)
        let (schol_in, schol) = scope.new_collection::<(S, T), isize>();

        // ---- Rule 1 (<-0): under_department(X, Y, t) :- enroll(X, Z), in_department(Z, Y, t) ----
        let enroll_by_z = enroll.map(|(x, z)| (z, x));
        let in_dept_by_z = in_dept.map(|((z, y), t)| (z, (y, t)));
        let under_dept = enroll_by_z
            .join(&in_dept_by_z)
            .map(|(_z, (x, (y, t)))| (x, y, t))
            .distinct();

        let tx1 = tx.clone();
        under_dept
            .consolidate()
            .inspect(move |((x, y, t), _, m)| {
                if *m > 0 {
                    let _ = tx1.send(record_edge(*t, x, y, "under_department", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        // ---- Rule 2 (<-1): eligible(X, t+1) :- under_department(X, Y, t), scholarship(Y, t) ----
        let ud_by_y = under_dept.map(|(x, y, t)| ((y, t), x));
        let schol_by_y = schol.map(|(y, t)| ((y, t), ()));
        let eligible = ud_by_y
            .join(&schol_by_y)
            .map(|((_y, t), (x, ()))| (x, t + 1))
            .filter(move |(_, t)| *t <= tmax)
            .distinct();

        let tx2 = tx.clone();
        eligible
            .consolidate()
            .inspect(move |((x, t), _, m)| {
                if *m > 0 {
                    let _ = tx2.send(record_node(*t, x, "eligible", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        // Also emit the *fact* atoms (in_department and scholarship) so they show
        // up in our output the same way PyReason traces them.
        let tx3 = tx.clone();
        in_dept
            .consolidate()
            .inspect(move |(((z, y), t), _, m)| {
                if *m > 0 {
                    let _ = tx3.send(record_edge(*t, z, y, "in_department", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        let tx4 = tx.clone();
        schol
            .consolidate()
            .inspect(move |((y, t), _, m)| {
                if *m > 0 {
                    let _ = tx4.send(record_node(*t, y, "scholarship", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        (enroll_in, in_dept_in, schol_in)
    });

    enroll_in.insert((s("alice"), s("math")));
    enroll_in.insert((s("bob"), s("math")));
    enroll_in.insert((s("mary"), s("cs")));

    for t in 0..=tmax {
        in_dept_in.insert(((s("math"), s("math_dept")), t));
        in_dept_in.insert(((s("cs"), s("cs_dept")), t));
        schol_in.insert((s("math_dept"), t));
    }

    enroll_in.advance_to(1);
    enroll_in.flush();
    in_dept_in.advance_to(1);
    in_dept_in.flush();
    schol_in.advance_to(1);
    schol_in.flush();

    worker.step_while(|| probe.less_than(enroll_in.time()));
}
