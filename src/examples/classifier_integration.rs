//! DD port of classifier_integration_ex.py.
//!
//! The torch classifier produces (deterministic with seed 42) two facts:
//!   fraud(fraud_detector)      : [1.0, 1.0]
//!   legitimate(fraud_detector) : [0.0, 1.0]  -- no-info, not traced
//!
//! Rules (both at t = 0 since pr.reason() defaults to a single timestep):
//!   requires_investigation(acc) <- account(acc), fraud(fraud_detector), suspicious_location(acc)
//!   requires_investigation(y)   <- requires_investigation(x), associated(x, y)

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Iterate, Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_node, Row};

const ACCOUNTS: &[&str] = &["AccountA", "AccountB", "AccountC"];
const ASSOCIATED: &[(&str, &str)] = &[("AccountA", "AccountB"), ("AccountB", "AccountC")];

pub fn run() -> Vec<Row> {
    // Static facts from the classifier and the suspicious_location annotation.
    let mut rows = vec![record_node(0, "fraud_detector", "fraud", 1.0, 1.0)];
    rows.push(record_node(0, "AccountA", "suspicious_location", 1.0, 1.0));

    let (tx, rx) = channel::<Row>();
    timely::execute_directly(move |worker| {
        run_in_worker(worker, tx.clone());
    });
    rows.extend(rx.iter());
    rows
}

fn run_in_worker<A: timely::communication::Allocate>(
    worker: &mut timely::worker::Worker<A>,
    tx: Sender<Row>,
) {
    let mut probe = Handle::new();

    let (mut account_in, mut fraud_in, mut susp_in, mut assoc_in) =
        worker.dataflow::<u32, _, _>(|scope| {
            let (account_in, account) = scope.new_collection::<String, isize>();
            let (fraud_in, fraud) = scope.new_collection::<String, isize>();
            let (susp_in, susp) = scope.new_collection::<String, isize>();
            let (assoc_in, assoc) = scope.new_collection::<(String, String), isize>();

            // Rule 1: requires_investigation(acc) ⇐ account(acc), fraud(some_fd),
            //         suspicious_location(acc).
            // Equivalent to: account ∩ suspicious_location, conditional on fraud being non-empty.
            let fraud_keyed = fraud.map(|_| ((), ()));
            let seed = account
                .map(|a| (a, ()))
                .join(&susp.map(|a| (a, ())))
                .map(|(a, ((), ()))| ((), a))
                .join(&fraud_keyed)
                .map(|((), (a, ()))| a);

            // Rule 2 (propagation): closure under associated edges.
            let propagated = seed.iterate(|r| {
                let assoc_e = assoc.enter(&r.scope());
                let seed_e = seed.enter(&r.scope());
                let by_x = r.map(|x| (x, ()));
                let assoc_by_x = assoc_e.map(|(x, y)| (x, y));
                let derived = by_x.join(&assoc_by_x).map(|(_x, ((), y))| y);
                r.concat(&seed_e).concat(&derived).distinct()
            });

            propagated
                .consolidate()
                .inspect(move |(x, _, m)| {
                    if *m > 0 {
                        let _ = tx.send(record_node(0, x, "requires_investigation", 1.0, 1.0));
                    }
                })
                .probe_with(&mut probe);

            (account_in, fraud_in, susp_in, assoc_in)
        });

    for a in ACCOUNTS {
        account_in.insert(a.to_string());
    }
    fraud_in.insert("fraud_detector".to_string());
    susp_in.insert("AccountA".to_string());
    for (a, b) in ASSOCIATED {
        assoc_in.insert((a.to_string(), b.to_string()));
    }

    account_in.advance_to(1);
    account_in.flush();
    fraud_in.advance_to(1);
    fraud_in.flush();
    susp_in.advance_to(1);
    susp_in.flush();
    assoc_in.advance_to(1);
    assoc_in.flush();

    worker.step_while(|| probe.less_than(account_in.time()));
}
