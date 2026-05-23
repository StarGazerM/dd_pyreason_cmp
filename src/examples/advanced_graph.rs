//! DD port of advanced_graph_ex.py (and text.py — same rules, different tmax).
//!
//! Rules:
//!   popular(x)        <-1 popular(y), Friends(x,y)
//!   cool_car(x)       <-1 owns_car(x,y), Car_4(y)
//!   cool_pet(x)       <-1 owns_pet(x,y), Pet_2(y)
//!   trendy(x)         <-  cool_car(x), cool_pet(x)
//!   car_friend(x,y)   <-  owns_car(x,z), owns_car(y,z)        [on existing edges]
//!   same_color_car(x,y) <- owns_car(x,c1), owns_car(y,c2)     [on existing edges]
//!
//! `infer_edges` is False on every rule, so the edge-valued rules
//! (car_friend, same_color_car) only fire for (x,y) pairs that already exist
//! as edges in the graph. The friendship edges are the only such pairs.
//!
//! Graph attributes (owns_car, owns_pet, Friends, Pet_N, Car_N) are STATIC —
//! true at every timestep. Non-persistent mode means derived atoms reset each
//! timestep, but since the body atoms of cool_car/cool_pet/car_friend/
//! same_color_car are all static, those derived atoms re-fire identically at
//! every t in [1, tmax].

use std::sync::mpsc::{channel, Sender};

use differential_dataflow::input::Input;
use differential_dataflow::operators::{Iterate, Join, Threshold};
use timely::dataflow::operators::probe::Handle;

use crate::{record_edge, record_node, Row};

type Person = String;
type T = u32;

fn p(s: &str) -> Person {
    s.to_string()
}

const FRIENDSHIPS: &[(&str, &str)] = &[
    ("customer_2", "customer_1"), ("customer_0", "customer_1"), ("customer_0", "customer_2"),
    ("customer_3", "customer_4"), ("customer_4", "customer_0"), ("customer_5", "customer_3"),
    ("customer_6", "customer_0"), ("customer_5", "customer_6"), ("customer_4", "customer_5"),
    ("customer_3", "customer_1"),
];

const CAR_OWN: &[(&str, &str)] = &[
    ("customer_1", "Car_0"), ("customer_2", "Car_1"), ("customer_0", "Car_2"),
    ("customer_3", "Car_3"), ("customer_4", "Car_4"), ("customer_3", "Car_0"),
    ("customer_2", "Car_3"), ("customer_5", "Car_5"), ("customer_6", "Car_6"),
    ("customer_0", "Car_7"), ("customer_1", "Car_8"), ("customer_4", "Car_9"),
    ("customer_3", "Car_10"), ("customer_2", "Car_11"), ("customer_5", "Car_2"),
    ("customer_6", "Car_4"),
];

const PET_OWN: &[(&str, &str)] = &[
    ("customer_1", "Pet_1"), ("customer_2", "Pet_1"), ("customer_2", "Pet_0"),
    ("customer_0", "Pet_0"), ("customer_3", "Pet_2"), ("customer_4", "Pet_2"),
    ("customer_5", "Pet_3"), ("customer_6", "Pet_4"), ("customer_0", "Pet_4"),
];

/// Run with tmax=5 (matches advanced_graph_ex.py).
pub fn run() -> Vec<Row> {
    run_with_tmax(5)
}

/// Run with tmax=10 (matches text.py).
pub fn run_text() -> Vec<Row> {
    run_with_tmax(10)
}

fn run_with_tmax(tmax: T) -> Vec<Row> {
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

    let (mut friends_in, mut owns_car_in, mut owns_pet_in, mut pop_seed_in) =
        worker.dataflow::<u32, _, _>(|scope| {
            let (friends_in, friends) = scope.new_collection::<(Person, Person), isize>();
            let (owns_car_in, owns_car) = scope.new_collection::<(Person, Person), isize>();
            let (owns_pet_in, owns_pet) = scope.new_collection::<(Person, Person), isize>();
            let (pop_seed_in, pop_seed) = scope.new_collection::<(Person, T), isize>();

            // ---- Rule 1: popular(x, t+1) :- popular(y, t), Friends(x, y) ----
            let tx1 = tx.clone();
            let popular = pop_seed.iterate(|p| {
                let f = friends.enter(&p.scope());
                let seed = pop_seed.enter(&p.scope());

                let p_by_y = p.map(|(y, t)| (y, t));
                let f_by_y = f.map(|(x, y)| (y, x));
                let derived = p_by_y
                    .join(&f_by_y)
                    .map(|(_y, (t, x))| (x, t + 1))
                    .filter(move |(_, t)| *t <= tmax);

                p.concat(&seed).concat(&derived).distinct()
            });
            popular
                .consolidate()
                .inspect(move |((x, t), _, m)| {
                    if *m > 0 {
                        let _ = tx1.send(record_node(*t, x, "popular", 1.0, 1.0));
                    }
                })
                .probe_with(&mut probe);

            // ---- Rule 2: cool_car(x) <-1 owns_car(x, y), Car_4(y) ----
            // y must equal "Car_4". Output at t in [1, tmax] for each qualifying x.
            let cool_car = owns_car
                .filter(|(_, y)| y == "Car_4")
                .map(|(x, _)| x)
                .flat_map(move |x| (1..=tmax).map(move |t| (x.clone(), t)))
                .distinct();
            let tx2 = tx.clone();
            cool_car.consolidate().inspect(move |((x, t), _, m)| {
                if *m > 0 {
                    let _ = tx2.send(record_node(*t, x, "cool_car", 1.0, 1.0));
                }
            });

            // ---- Rule 3: cool_pet(x) <-1 owns_pet(x, y), Pet_2(y) ----
            let cool_pet = owns_pet
                .filter(|(_, y)| y == "Pet_2")
                .map(|(x, _)| x)
                .flat_map(move |x| (1..=tmax).map(move |t| (x.clone(), t)))
                .distinct();
            let tx3 = tx.clone();
            cool_pet.consolidate().inspect(move |((x, t), _, m)| {
                if *m > 0 {
                    let _ = tx3.send(record_node(*t, x, "cool_pet", 1.0, 1.0));
                }
            });

            // ---- Rule 4: trendy(x) <- cool_car(x), cool_pet(x)   (same t) ----
            let trendy = cool_car
                .map(|(x, t)| ((x, t), ()))
                .join(&cool_pet.map(|(x, t)| ((x, t), ())))
                .map(|((x, t), ((), ()))| (x, t))
                .distinct();
            let tx4 = tx.clone();
            trendy.consolidate().inspect(move |((x, t), _, m)| {
                if *m > 0 {
                    let _ = tx4.send(record_node(*t, x, "trendy", 1.0, 1.0));
                }
            });

            // ---- Rule 5: car_friend(x, y) <- owns_car(x, z), owns_car(y, z)  on existing (x,y) edges ----
            // The "existing edges" are exactly the friendships (DiGraph from the example).
            let oc_x = owns_car.map(|(x, z)| (z, x));
            let oc_y = owns_car.map(|(y, z)| (z, y));
            let xy_pairs = oc_x.join(&oc_y).map(|(_z, (x, y))| (x, y)).distinct();
            let existing_edges = friends.clone();
            let car_friend_pairs = xy_pairs
                .map(|(x, y)| ((x, y), ()))
                .join(&existing_edges.map(|(x, y)| ((x, y), ())))
                .map(|((x, y), _)| (x, y))
                .distinct();
            // Expand to all timesteps in [0, tmax]
            let car_friend = car_friend_pairs
                .flat_map(move |(x, y)| (0..=tmax).map(move |t| ((x.clone(), y.clone()), t)))
                .distinct();
            let tx5 = tx.clone();
            car_friend.consolidate().inspect(move |(((x, y), t), _, m)| {
                if *m > 0 {
                    let _ = tx5.send(record_edge(*t, x, y, "car_friend", 1.0, 1.0));
                }
            });

            // ---- Rule 6: same_color_car(x, y) <- owns_car(x, c1), owns_car(y, c2)   on existing edges ----
            // Independent c1, c2 ⇒ any pair (x, y) where both own at least one car.
            let owns_any_car = owns_car.map(|(x, _)| x).distinct();
            let pair_owns = owns_any_car
                .map(|x| ((), x))
                .join(&owns_any_car.map(|y| ((), y)))
                .map(|((), (x, y))| (x, y));
            let same_color_pairs = pair_owns
                .map(|(x, y)| ((x, y), ()))
                .join(&existing_edges.map(|(x, y)| ((x, y), ())))
                .map(|((x, y), _)| (x, y))
                .distinct();
            let same_color = same_color_pairs
                .flat_map(move |(x, y)| (0..=tmax).map(move |t| ((x.clone(), y.clone()), t)))
                .distinct();
            let tx6 = tx.clone();
            same_color
                .consolidate()
                .inspect(move |(((x, y), t), _, m)| {
                    if *m > 0 {
                        let _ = tx6.send(record_edge(*t, x, y, "same_color_car", 1.0, 1.0));
                    }
                })
                .probe_with(&mut probe);

            (friends_in, owns_car_in, owns_pet_in, pop_seed_in)
        });

    for (a, b) in FRIENDSHIPS {
        friends_in.insert((p(a), p(b)));
    }
    for (owner, car) in CAR_OWN {
        owns_car_in.insert((p(owner), p(car)));
    }
    for (owner, pet) in PET_OWN {
        owns_pet_in.insert((p(owner), p(pet)));
    }
    // Fact: popular(customer_0) at t = 0..=5
    for t in 0..=5u32.min(tmax) {
        pop_seed_in.insert((p("customer_0"), t));
    }

    friends_in.advance_to(1);
    friends_in.flush();
    owns_car_in.advance_to(1);
    owns_car_in.flush();
    owns_pet_in.advance_to(1);
    owns_pet_in.flush();
    pop_seed_in.advance_to(1);
    pop_seed_in.flush();

    worker.step_while(|| probe.less_than(friends_in.time()));
}
