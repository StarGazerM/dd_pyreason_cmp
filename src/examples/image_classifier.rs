//! DD port of image_classifier_ex.py.
//!
//! The ViT classifier deterministically maps each image to a single winning
//! label among the seven allowed classes (captured offline by running the
//! model). We inject those as facts and apply the same rule cascade:
//!
//!   is_fish(x)        <-0 goldfish(x) | tench(x)
//!   is_shark(x)       <-0 tigershark(x) | hammerhead(x) | greatwhiteshark(x)
//!   is_scary(x)       <-0 is_shark(x)
//!   is_flamingo(x)    <-0 flamingo(x)
//!   is_bird(x)        <-0 flamingo(x) | baldeagle(x)
//!   is_eagle(x)       <-0 baldeagle(x)
//!   can_fly(x)        <-0 is_bird(x)
//!   likes_to_eat(y,x) <-0 is_shark(y), is_fish(x)      [infer_edges=True]
//!   likes_to_eat(y,x) <-0 is_flamingo(y), is_fish(x)   [infer_edges=True]

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_edge, record_node, Row};

/// (image, winning_label) -- captured by actually running the ViT.
const CLASSIFIER_FACTS: &[(&str, &str)] = &[
    ("Flamingo_1", "flamingo"),
    ("Flamingo_2", "flamingo"),
    ("eagle_1", "baldeagle"),
    ("eagle_2", "baldeagle"),
    ("fish_1", "goldfish"),
    ("fish_2", "goldfish"),
    ("shark_1", "tigershark"),
    ("shark_2", "tigershark"),
    ("shark_3", "hammerhead"),
];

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

    let mut facts_in = worker.dataflow::<u32, _, _>(|scope| {
        // (image, label) -- raw classifier output.
        let (facts_in, facts) = scope.new_collection::<(String, String), isize>();

        // is_fish(x) <- goldfish(x) | tench(x)
        let is_fish = facts
            .filter(|(_, l)| l == "goldfish" || l == "tench")
            .map(|(x, _)| x)
            .distinct();
        // is_shark(x) <- tigershark(x) | hammerhead(x) | greatwhiteshark(x)
        let is_shark = facts
            .filter(|(_, l)| l == "tigershark" || l == "hammerhead" || l == "greatwhiteshark")
            .map(|(x, _)| x)
            .distinct();
        let is_flamingo = facts
            .filter(|(_, l)| l == "flamingo")
            .map(|(x, _)| x)
            .distinct();
        let is_eagle = facts
            .filter(|(_, l)| l == "baldeagle")
            .map(|(x, _)| x)
            .distinct();
        let is_bird = facts
            .filter(|(_, l)| l == "flamingo" || l == "baldeagle")
            .map(|(x, _)| x)
            .distinct();
        let is_scary = is_shark.clone();
        let can_fly = is_bird.clone();

        let tx_facts = tx.clone();
        facts
            .consolidate()
            .inspect(move |((x, l), _, m)| {
                if *m > 0 {
                    let _ = tx_facts.send(record_node(0, x, l, 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        macro_rules! emit_node {
            ($coll:expr, $pred:literal) => {{
                let txp = tx.clone();
                $coll
                    .consolidate()
                    .inspect(move |(x, _, m)| {
                        if *m > 0 {
                            let _ = txp.send(record_node(0, x, $pred, 1.0, 1.0));
                        }
                    })
                    .probe_with(&mut probe);
            }};
        }
        emit_node!(is_fish.clone(), "is_fish");
        emit_node!(is_shark.clone(), "is_shark");
        emit_node!(is_scary, "is_scary");
        emit_node!(is_flamingo.clone(), "is_flamingo");
        emit_node!(is_eagle, "is_eagle");
        emit_node!(is_bird, "is_bird");
        emit_node!(can_fly, "can_fly");

        // likes_to_eat(y, x): sharks eat fish, flamingos eat fish.
        let predators = is_shark.concat(&is_flamingo).distinct();
        let likes_to_eat = predators
            .map(|y| ((), y))
            .join(&is_fish.map(|x| ((), x)))
            .map(|((), (y, x))| (y, x))
            .distinct();

        let tx_lte = tx.clone();
        likes_to_eat
            .consolidate()
            .inspect(move |((y, x), _, m)| {
                if *m > 0 {
                    let _ = tx_lte.send(record_edge(0, y, x, "likes_to_eat", 1.0, 1.0));
                }
            })
            .probe_with(&mut probe);

        facts_in
    });

    for (image, label) in CLASSIFIER_FACTS {
        facts_in.insert((image.to_string(), label.to_string()));
    }
    facts_in.advance_to(1);
    facts_in.flush();

    worker.step_while(|| probe.less_than(facts_in.time()));
}
