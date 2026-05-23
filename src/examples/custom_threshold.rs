//! DD port of custom_threshold_ex.py.
//!
//! Rule (custom thresholds: number≥1 AND percent≥100 of total):
//!   ViewedByAll(y) <- HaveAccess(x, y), Viewed(x)
//!
//! HaveAccess: Zach/Justin/Michelle/Amy -> TextMessage (static, 4 sources).
//! Viewed facts:
//!   Viewed(Zach), Viewed(Justin)       t in [0, 3]
//!   Viewed(Michelle)                   t in [1, 3]
//!   Viewed(Amy)                        t in [2, 3]
//!
//! ViewedByAll(TextMessage) requires ALL 4 access-holders to be Viewed (=100%).
//! Fires at t = 2 and t = 3.

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Count, Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_node, Row};

type T = u32;

pub fn run() -> Vec<Row> {
    let (tx, rx) = channel::<Row>();
    timely::execute_directly(move |worker| {
        run_in_worker(worker, tx.clone());
    });
    rx.iter().collect()
}

fn run_in_worker<A: timely::communication::Allocate>(
    worker: &mut timely::worker::Worker<A>,
    tx: Sender<Row>,
) {
    let mut probe = Handle::new();

    let (mut access_in, mut viewed_in) = worker.dataflow::<u32, _, _>(|scope| {
        // HaveAccess(x, y) -- static.
        let (access_in, access) = scope.new_collection::<(String, String), isize>();
        // Viewed(x, t) -- time-scoped.
        let (viewed_in, viewed) = scope.new_collection::<(String, T), isize>();

        // For each timestep t, compute:
        //   - per-y total = |{x : HaveAccess(x, y)}|
        //   - per-(y, t) qualified count = |{x : HaveAccess(x, y) ∧ Viewed(x, t)}|
        //   - fire ViewedByAll(y, t) iff qualified == total AND total ≥ 1.
        let total_per_y = access
            .map(|(_, y)| y)
            .count(); // (y, isize)
        let qual_pairs = access
            .map(|(x, y)| (x, y))
            .join_map(&viewed.map(|(x, t)| (x, t)), |_x, y, t| (y.clone(), *t)); // (y, t)
        let qual_per_yt = qual_pairs.count(); // ((y, t), isize)

        // Expand total_per_y across all distinct timesteps present in viewed.
        let all_ts = viewed.map(|(_, t)| t).distinct();
        let total_per_yt = total_per_y
            .map(|(y, n)| ((), (y, n)))
            .join(&all_ts.map(|t| ((), t)))
            .map(|((), ((y, n), t))| ((y, t), n));

        let viewed_by_all = qual_per_yt
            .map(|((y, t), q)| ((y, t), q))
            .join(&total_per_yt)
            .filter(|((_, _), (q, total))| *q == *total && *total >= 1)
            .map(|((y, t), _)| (y, t))
            .distinct();

        let tx_v = tx.clone();
        viewed_by_all
            .consolidate()
            .inspect(move |((y, t), _, m)| {
                if *m > 0 {
                    let _ = tx_v.send(record_node(*t, y, "ViewedByAll", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        // Also emit the Viewed facts (snapshot includes them).
        let tx_view = tx.clone();
        viewed
            .consolidate()
            .inspect(move |((x, t), _, m)| {
                if *m > 0 {
                    let _ = tx_view.send(record_node(*t, x, "Viewed", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        (access_in, viewed_in)
    });

    let access_pairs = [
        ("Zach", "TextMessage"),
        ("Justin", "TextMessage"),
        ("Michelle", "TextMessage"),
        ("Amy", "TextMessage"),
    ];
    for (x, y) in access_pairs {
        access_in.insert((x.to_string(), y.to_string()));
    }

    let viewed_facts: &[(&str, u32, u32)] = &[
        ("Zach", 0, 3),
        ("Justin", 0, 3),
        ("Michelle", 1, 3),
        ("Amy", 2, 3),
    ];
    for (x, s, e) in viewed_facts {
        for t in *s..=*e {
            viewed_in.insert((x.to_string(), t));
        }
    }

    access_in.advance_to(1);
    access_in.flush();
    viewed_in.advance_to(1);
    viewed_in.flush();

    worker.step_while(|| probe.less_than(access_in.time()));
}
