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

use timely::dataflow::operators::probe::Handle;
use differential_dataflow::input::Input;
use differential_dataflow::operators::{Iterate, Join, Threshold};

type Person = String;
type PrTime = u32;   // PyReason logical clock

fn p(s: &str) -> Person { s.to_string() }

fn main() {
    let tmax: PrTime = 2;

    timely::execute_from_args(std::env::args(), move |worker| {
        let mut probe = Handle::new();

        let (mut friends_in, mut owns_in, mut popular_in) = worker.dataflow::<u32, _, _>(|scope| {
            let (friends_in,   friends)  = scope.new_collection::<(Person, Person), isize>();
            let (owns_in,      owns)     = scope.new_collection::<(Person, Person), isize>();
            let (popular_in,   pop_seed) = scope.new_collection::<(Person, PrTime), isize>();

            // Recursive Datalog: popular ∪ { (x,t+1) : popular(y,t), F(x,y), owns(y,z), owns(x,z), t<tmax }
            let popular = pop_seed.iterate(|p| {
                let friends = friends.enter(&p.scope());
                let owns    = owns.enter(&p.scope());
                let pop_seed = pop_seed.enter(&p.scope());

                // popular(y, t)  joined on y with  Friends(x, y) keyed by y
                let f_by_y = friends.map(|(x, y)| (y, x));
                let p_by_y = p.map(|(y, t)| (y, t));
                let py_fx  = p_by_y.join(&f_by_y);      // (y, (t, x))

                // join with owns(y, z) keyed by y
                let o_by_y = owns.map(|(y, z)| (y, z));
                let py_fx_oy = py_fx.join(&o_by_y);     // (y, ((t, x), z))

                // now key by (x, z) and join with owns(x, z)
                let xz = py_fx_oy.map(|(_y, ((t, x), z))| ((x, z), t));
                let o_xz = owns.map(|p| (p, ()));
                let derived = xz.join(&o_xz)
                    .map(|((x, _z), (t, _))| (x, t + 1))
                    .filter(move |(_, t)| *t <= tmax);

                // union with seeds; dedup so the fixed-point terminates
                p.concat(&pop_seed).concat(&derived).distinct()
            });

            popular
                .consolidate()
                .inspect(|x| println!("DD-POPULAR: {:?}", x))
                .probe_with(&mut probe);

            (friends_in, owns_in, popular_in)
        });

        if worker.index() == 0 {
            // Static graph
            friends_in.insert((p("Justin"), p("Mary")));
            friends_in.insert((p("John"),   p("Mary")));
            friends_in.insert((p("John"),   p("Justin")));

            owns_in.insert((p("Mary"),   p("Cat")));
            owns_in.insert((p("Justin"), p("Cat")));
            owns_in.insert((p("Justin"), p("Dog")));
            owns_in.insert((p("John"),   p("Dog")));

            // Fact: popular(Mary) active at t = 0, 1, 2 (PyReason fact range [0,2])
            popular_in.insert((p("Mary"), 0));
            popular_in.insert((p("Mary"), 1));
            popular_in.insert((p("Mary"), 2));
        }

        friends_in.advance_to(1); friends_in.flush();
        owns_in.advance_to(1);    owns_in.flush();
        popular_in.advance_to(1); popular_in.flush();

        worker.step_while(|| probe.less_than(friends_in.time()));
    }).unwrap();
}
