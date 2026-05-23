//! DD port of infer_edges_ex.py.
//!
//! Rule (infer_edges=True):
//!   isConnectedTo(A, Y) <-1 isConnectedTo(Y, B),
//!                             Amsterdam_Airport_Schiphol(B),
//!                             Vnukovo_International_Airport(A)
//!
//! Body atoms are all static (graph attrs). A is constrained to be
//! "Vnukovo_International_Airport" (the only node carrying that label) and B
//! to be "Amsterdam_Airport_Schiphol". So the derived set is
//!   { (Vnukovo, Y) | (Y, Amsterdam) ∈ isConnectedTo }   at t = 1.
//!
//! In the source graph Riga is the only Y. Output: one new edge at t=1.
//!
//! The example sets save_graph_attributes_to_trace=True, so the snapshot
//! includes node-label atoms (one per node, predicate == node name) and the
//! original edges as `isConnectedTo` at t=0.

use std::sync::mpsc::{channel, Sender};

use crate::{record_edge, record_node, Row};

const NODES: &[&str] = &[
    "Amsterdam_Airport_Schiphol",
    "Riga_International_Airport",
    "Chișinău_International_Airport",
    "Yali",
    "Düsseldorf_Airport",
    "Pobedilovo_Airport",
    "Dubrovnik_Airport",
    "Hévíz-Balaton_Airport",
    "Athens_International_Airport",
    "Vnukovo_International_Airport",
];

const EDGES: &[(&str, &str)] = &[
    ("Pobedilovo_Airport", "Vnukovo_International_Airport"),
    ("Vnukovo_International_Airport", "Hévíz-Balaton_Airport"),
    ("Düsseldorf_Airport", "Dubrovnik_Airport"),
    ("Dubrovnik_Airport", "Athens_International_Airport"),
    ("Riga_International_Airport", "Amsterdam_Airport_Schiphol"),
    ("Riga_International_Airport", "Düsseldorf_Airport"),
    ("Chișinău_International_Airport", "Riga_International_Airport"),
    ("Amsterdam_Airport_Schiphol", "Yali"),
];

pub fn run() -> Vec<Row> {
    // Build static graph atoms at t=0
    let mut rows: Vec<Row> = NODES
        .iter()
        .map(|n| record_node(0, n, n, 1.0, 1.0))
        .collect();
    for (a, b) in EDGES {
        rows.push(record_edge(0, a, b, "isConnectedTo", 1.0, 1.0));
    }

    // Derive via DD (overkill for this rule, but exercises the same machinery).
    let (tx, rx) = channel::<Row>();
    timely::execute_directly(move |worker| {
        derive_in_worker(worker, tx.clone());
    });
    rows.extend(rx.iter());
    rows
}

fn derive_in_worker<A: timely::communication::Allocate>(
    worker: &mut timely::worker::Worker<A>,
    tx: Sender<Row>,
) {
    use differential_dataflow::input::Input;
    use differential_dataflow::operators::{Join, Threshold};
    use timely::dataflow::operators::probe::Handle;

    let mut probe = Handle::new();
    let (mut edges_in, mut amsterdam_in, mut vnukovo_in) =
        worker.dataflow::<u32, _, _>(|scope| {
            let (edges_in, edges) = scope.new_collection::<(String, String), isize>();
            let (amsterdam_in, amsterdam) = scope.new_collection::<String, isize>();
            let (vnukovo_in, vnukovo) = scope.new_collection::<String, isize>();

            // isConnectedTo(Y, B) keyed by B, joined with Amsterdam(B) ⇒ Y
            let by_b = edges.map(|(y, b)| (b, y));
            let amst_by_b = amsterdam.map(|b| (b, ()));
            let ys = by_b.join(&amst_by_b).map(|(_b, (y, ()))| y);

            // Cross-product with Vnukovo(A): emit (A=Vnukovo, Y) at t=1
            let ays = ys
                .map(|y| ((), y))
                .join(&vnukovo.map(|a| ((), a)))
                .map(|((), (y, a))| (a, y))
                .distinct();

            ays.consolidate()
                .inspect(move |((a, y), _, m)| {
                    if *m > 0 {
                        let _ = tx.send(record_edge(1, a, y, "isConnectedTo", 1.0, 1.0));
                    }
                })
                .probe_with(&mut probe);

            (edges_in, amsterdam_in, vnukovo_in)
        });

    for (a, b) in EDGES {
        edges_in.insert((a.to_string(), b.to_string()));
    }
    amsterdam_in.insert("Amsterdam_Airport_Schiphol".to_string());
    vnukovo_in.insert("Vnukovo_International_Airport".to_string());

    edges_in.advance_to(1);
    edges_in.flush();
    amsterdam_in.advance_to(1);
    amsterdam_in.flush();
    vnukovo_in.advance_to(1);
    vnukovo_in.flush();

    worker.step_while(|| probe.less_than(edges_in.time()));
}
