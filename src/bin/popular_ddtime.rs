// DD equivalent of PyReason's basic_tutorial_ex.py, take 2.
//
// Approach: USE DD's LOGICAL TIME as PyReason's clock. We insert the seed
// `popular(Mary)` at DD times 0, 1, 2 (matching PyReason fact range [0,2]).
// We want a rule "popular at DD-time t+1 if popular at DD-time t".
//
// DD has no built-in `delay`/`z^-1` operator. To express the temporal shift
// at all we have to write the derived `popular(x)` values back into the
// input handle at the next DD timestamp. That is essentially a manual
// driver loop that mirrors what PyReason itself does timestep-by-timestep.
//
// This contrasts with DBSP, where `delay` (z^-1) is a first-class operator
// and the same rule can be written as a circuit fragment without an external
// driver loop.
//
// We expose `popular_at(t)` by reading consolidated output bucketed per DD-time.

use timely::dataflow::operators::probe::Handle;
use differential_dataflow::input::Input;
use differential_dataflow::operators::{Join, Threshold};

type Person = String;
fn p(s: &str) -> Person { s.to_string() }

fn main() {
    let tmax: u32 = 2;

    timely::execute_from_args(std::env::args(), move |worker| {
        let mut probe = Handle::new();

        let (mut friends_in, mut owns_in, mut popular_in) = worker.dataflow::<u32, _, _>(|scope| {
            let (friends_in, friends) = scope.new_collection::<(Person, Person), isize>();
            let (owns_in,    owns)    = scope.new_collection::<(Person, Person), isize>();
            let (popular_in, popular) = scope.new_collection::<Person, isize>();

            // Single-step body grounding: at the CURRENT DD-time, who *would*
            // become popular at the next DD-time?  Rule body has no time data.
            let f_by_y = friends.map(|(x, y)| (y, x));      // key on y
            let o_by_y = owns.map(|(y, z)| (y, z));
            let o_xz   = owns.map(|(x, z)| ((x, z), ()));

            let derived =
                popular.map(|y| (y, ()))                    // popular(y)
                    .join(&f_by_y)                          // (y, (_, x))
                    .map(|(y, (_, x))| (y, x))
                    .join(&o_by_y)                          // (y, (x, z))
                    .map(|(_y, (x, z))| ((x, z), ()))
                    .join(&o_xz)                            // ((x,z), ((), ()))
                    .map(|((x, _z), _)| x)
                    .distinct();

            derived
                .consolidate()
                .inspect(|x| println!("DD-DERIVED-AT-NEXT-TICK: {:?}", x))
                .probe_with(&mut probe);

            popular
                .consolidate()
                .inspect(|x| println!("DD-POPULAR-NOW: {:?}", x))
                .probe_with(&mut probe);

            (friends_in, owns_in, popular_in)
        });

        if worker.index() == 0 {
            friends_in.insert((p("Justin"), p("Mary")));
            friends_in.insert((p("John"),   p("Mary")));
            friends_in.insert((p("John"),   p("Justin")));
            owns_in.insert((p("Mary"),   p("Cat")));
            owns_in.insert((p("Justin"), p("Cat")));
            owns_in.insert((p("Justin"), p("Dog")));
            owns_in.insert((p("John"),   p("Dog")));

            // The PyReason fact: popular(Mary) on t in [0,2].
            popular_in.insert(p("Mary"));
        }

        // DD-time 0: only Mary popular. Derived = {Justin}, which we *would*
        // need to re-insert at DD-time 1. We do it manually below.
        friends_in.advance_to(1); friends_in.flush();
        owns_in.advance_to(1);    owns_in.flush();
        popular_in.advance_to(1); popular_in.flush();
        worker.step_while(|| probe.less_than(friends_in.time()));
        println!("--- after t=0 ---");

        // At t=1: Mary is still popular (fact range), and Justin is now popular
        // because the rule fired at t=0.  In DBSP this would happen automatically
        // via z^-1; here we manually push Justin in.
        if worker.index() == 0 {
            popular_in.insert(p("Justin"));
        }
        friends_in.advance_to(2); friends_in.flush();
        owns_in.advance_to(2);    owns_in.flush();
        popular_in.advance_to(2); popular_in.flush();
        worker.step_while(|| probe.less_than(friends_in.time()));
        println!("--- after t=1 ---");

        // At t=2: rule fired again at t=1 producing John.
        if worker.index() == 0 {
            popular_in.insert(p("John"));
        }
        friends_in.advance_to(3); friends_in.flush();
        owns_in.advance_to(3);    owns_in.flush();
        popular_in.advance_to(3); popular_in.flush();
        worker.step_while(|| probe.less_than(friends_in.time()));
        println!("--- after t=2 ---");

        let _ = tmax;
    }).unwrap();
}
