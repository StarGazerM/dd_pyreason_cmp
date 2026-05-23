#!/usr/bin/env python3
"""
Generate PyReason expected-output snapshots for dd_pyreason_cmp tests.

For each example we reproduce its setup, run pr.reason(), and dump the rule
trace as a normalized CSV: kind,t,c1,c2,predicate,lower,upper

The CSV captures the latest bound for each (component, predicate) at each
timestep -- the same view pr.filter_and_sort_{nodes,edges}() exposes. Sorted
lexicographically so diffs are stable.

PyReason location
-----------------
This script depends on an importable `pyreason` package. Resolution order:
  1. `PYREASON_PATH` environment variable, if set, is prepended to sys.path.
  2. Otherwise we assume the layout `<pyreason_checkout>/dd_pyreason_cmp/...`
     and use `..` from the dd_pyreason_cmp root as PyReason's source root.
  3. If neither works, fall back to whatever `pip install pyreason` provided
     (may not match the in-repo copy and will silently produce different
     snapshots).

Snapshot stability requires a known PyReason version. The committed snapshots
were generated against `<pyreason_checkout>/pyreason` at the commit recorded
in PYREASON_COMMIT.txt (see README).

Run:   python3 generate_snapshots.py [example_name ...]
       (omit args to regenerate all snapshots)

       PYREASON_PATH=/path/to/pyreason python3 generate_snapshots.py
"""

import csv
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SNAPSHOTS_DIR = ROOT / "snapshots"
SNAPSHOTS_DIR.mkdir(exist_ok=True)

# Resolve PyReason source location.
_env_path = os.environ.get("PYREASON_PATH")
if _env_path:
    PYREASON_ROOT = Path(_env_path).resolve()
elif (ROOT.parent / "pyreason" / "__init__.py").exists():
    # Default layout: dd_pyreason_cmp/ nested inside pyreason checkout.
    PYREASON_ROOT = ROOT.parent
else:
    PYREASON_ROOT = None  # rely on pip-installed pyreason; warn below.

if PYREASON_ROOT is not None:
    sys.path.insert(0, str(PYREASON_ROOT))

import networkx as nx
import pyreason as pr

if PYREASON_ROOT is None:
    print(
        f"warning: using pip-installed pyreason at {pr.__file__}; snapshots\n"
        f"  may diverge from those committed in {SNAPSHOTS_DIR}.\n"
        f"  Set PYREASON_PATH=/path/to/pyreason to use a specific source tree.",
        file=sys.stderr,
    )


def _latest_per_timestep(trace, tmax):
    """Walk a rule_trace_(node|edge), keep the LAST consistent bound for each
    (component, predicate) at each timestep. Matches Filter.filter_and_sort_*'s
    semantics: within a timestep, later writes overwrite earlier ones."""
    latest = [{} for _ in range(tmax + 1)]
    for t, _fp, comp, label, bnd, consistent, _trig, _name, _msg in trace:
        if not consistent:
            continue
        latest[t][(comp, label.get_value())] = (bnd.lower, bnd.upper)
    return latest


def dump_snapshot(interpretation, out_path):
    # interpretation.tmax may be unset when the example calls pr.reason() with
    # no `timesteps` arg; fall back to the max t actually seen in the trace.
    tmax_attr = getattr(interpretation, "tmax", None)
    trace_tmax = max(
        (row[0] for row in interpretation.rule_trace_node), default=0
    )
    edge_trace_tmax = max(
        (row[0] for row in interpretation.rule_trace_edge), default=0
    )
    if tmax_attr is None or tmax_attr < 0:
        tmax = max(trace_tmax, edge_trace_tmax)
    else:
        tmax = max(tmax_attr, trace_tmax, edge_trace_tmax)

    node_state = _latest_per_timestep(interpretation.rule_trace_node, tmax)
    edge_state = _latest_per_timestep(interpretation.rule_trace_edge, tmax)

    rows = []
    for t in range(tmax + 1):
        for (comp, pred), (lo, up) in node_state[t].items():
            rows.append(("node", t, str(comp), "", pred, lo, up))
        for ((src, tgt), pred), (lo, up) in edge_state[t].items():
            rows.append(("edge", t, str(src), str(tgt), pred, lo, up))

    rows.sort()
    with open(out_path, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["kind", "t", "c1", "c2", "predicate", "lower", "upper"])
        for r in rows:
            w.writerow(r)


# ---------------------------------------------------------------------------
# Per-example setup functions. Each one resets pyreason state, builds the
# example's graph/rules/facts (mirroring examples/<name>.py), runs reason(),
# and returns the interpretation.
# ---------------------------------------------------------------------------

def example_basic_tutorial():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()

    g = nx.DiGraph()
    g.add_nodes_from(["John", "Mary", "Justin"])
    g.add_nodes_from(["Dog", "Cat"])
    g.add_edge("Justin", "Mary", Friends=1)
    g.add_edge("John", "Mary", Friends=1)
    g.add_edge("John", "Justin", Friends=1)
    g.add_edge("Mary", "Cat", owns=1)
    g.add_edge("Justin", "Cat", owns=1)
    g.add_edge("Justin", "Dog", owns=1)
    g.add_edge("John", "Dog", owns=1)

    pr.load_graph(g)
    pr.add_rule(pr.Rule(
        "popular(x) <-1 popular(y), Friends(x,y), owns(y,z), owns(x,z)",
        "popular_rule",
    ))
    pr.add_fact(pr.Fact("popular(Mary)", "popular_fact", 0, 2))
    return pr.reason(timesteps=2)


# ---- advanced_graph (shared with text.py, only tmax differs) ----

_ADV_FRIENDSHIPS = [
    ("customer_2", "customer_1"), ("customer_0", "customer_1"), ("customer_0", "customer_2"),
    ("customer_3", "customer_4"), ("customer_4", "customer_0"), ("customer_5", "customer_3"),
    ("customer_6", "customer_0"), ("customer_5", "customer_6"), ("customer_4", "customer_5"),
    ("customer_3", "customer_1"),
]

_ADV_CAR_OWN = [
    ("customer_1", "Car_0"), ("customer_2", "Car_1"), ("customer_0", "Car_2"),
    ("customer_3", "Car_3"), ("customer_4", "Car_4"), ("customer_3", "Car_0"),
    ("customer_2", "Car_3"), ("customer_5", "Car_5"), ("customer_6", "Car_6"),
    ("customer_0", "Car_7"), ("customer_1", "Car_8"), ("customer_4", "Car_9"),
    ("customer_3", "Car_10"), ("customer_2", "Car_11"), ("customer_5", "Car_2"),
    ("customer_6", "Car_4"),
]

_ADV_PET_OWN = [
    ("customer_1", "Pet_1"), ("customer_2", "Pet_1"), ("customer_2", "Pet_0"),
    ("customer_0", "Pet_0"), ("customer_3", "Pet_2"), ("customer_4", "Pet_2"),
    ("customer_5", "Pet_3"), ("customer_6", "Pet_4"), ("customer_0", "Pet_4"),
]


def _build_advanced_graph(tmax):
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True

    g = nx.DiGraph()

    for i in range(7):
        g.add_node(f"customer_{i}")
    for i in range(5):
        g.add_node(f"Pet_{i}", **{f"Pet_{i}": 1})
    for i in range(12):
        g.add_node(f"Car_{i}", **{f"Car_{i}": 1})

    for a, b in _ADV_FRIENDSHIPS:
        g.add_edge(a, b, Friends=1)
    for owner, car in _ADV_CAR_OWN:
        g.add_edge(owner, car, owns_car=1)
    for owner, pet in _ADV_PET_OWN:
        g.add_edge(owner, pet, owns_pet=1)

    pr.load_graph(g)
    pr.add_rule(pr.Rule("popular(x) <-1 popular(y), Friends(x,y)", "popular_pet_rule"))
    pr.add_rule(pr.Rule("cool_car(x) <-1 owns_car(x,y), Car_4(y)", "cool_car_rule"))
    pr.add_rule(pr.Rule("cool_pet(x) <-1 owns_pet(x,y), Pet_2(y)", "cool_pet_rule"))
    pr.add_rule(pr.Rule("trendy(x) <- cool_car(x), cool_pet(x)", "trendy_rule"))
    pr.add_rule(pr.Rule("car_friend(x,y) <- owns_car(x,z), owns_car(y,z)", "car_friend_rule"))
    pr.add_rule(pr.Rule("same_color_car(x, y) <- owns_car(x, c1), owns_car(y, c2)", "same_car_color_rule"))

    pr.add_fact(pr.Fact("popular(customer_0)", "popular-fact", 0, 5))
    return pr.reason(timesteps=tmax)


def example_advanced_graph():
    return _build_advanced_graph(tmax=5)


def example_text():
    return _build_advanced_graph(tmax=10)


# ---- infer_edges_ex ----

def example_infer_edges():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True
    pr.settings.canonical = True
    pr.settings.inconsistency_check = False
    pr.settings.static_graph_facts = False
    pr.settings.save_graph_attributes_to_trace = True

    g = nx.DiGraph()
    nodes = [
        "Amsterdam_Airport_Schiphol", "Riga_International_Airport",
        "Chișinău_International_Airport", "Yali", "Düsseldorf_Airport",
        "Pobedilovo_Airport", "Dubrovnik_Airport", "Hévíz-Balaton_Airport",
        "Athens_International_Airport", "Vnukovo_International_Airport",
    ]
    for n in nodes:
        g.add_node(n, **{n: 1})

    edges = [
        ("Pobedilovo_Airport", "Vnukovo_International_Airport"),
        ("Vnukovo_International_Airport", "Hévíz-Balaton_Airport"),
        ("Düsseldorf_Airport", "Dubrovnik_Airport"),
        ("Dubrovnik_Airport", "Athens_International_Airport"),
        ("Riga_International_Airport", "Amsterdam_Airport_Schiphol"),
        ("Riga_International_Airport", "Düsseldorf_Airport"),
        ("Chișinău_International_Airport", "Riga_International_Airport"),
        ("Amsterdam_Airport_Schiphol", "Yali"),
    ]
    for a, b in edges:
        g.add_edge(a, b, isConnectedTo=1)

    pr.load_graph(g)
    pr.add_rule(pr.Rule(
        "isConnectedTo(A, Y) <-1 isConnectedTo(Y, B), Amsterdam_Airport_Schiphol(B), Vnukovo_International_Airport(A)",
        "connected_rule_1",
        infer_edges=True,
    ))
    return pr.reason(timesteps=1)


# ---- load_rules_facts_from_file ----

def example_load_rules_facts():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True

    g = nx.DiGraph()
    g.add_nodes_from(["alice", "bob", "mary"])
    g.add_nodes_from(["math", "cs"])
    g.add_nodes_from(["math_dept", "cs_dept"])
    g.add_edge("alice", "math", enroll=1)
    g.add_edge("bob", "math", enroll=1)
    g.add_edge("mary", "cs", enroll=1)
    pr.load_graph(g)

    rules_csv = PYREASON_ROOT / "examples" / "load_rules_facts_from_file" / "inputs" / "rules.csv"
    facts_csv = PYREASON_ROOT / "examples" / "load_rules_facts_from_file" / "inputs" / "facts.csv"
    pr.add_rule_from_csv(str(rules_csv))
    pr.add_fact_from_csv(str(facts_csv))
    return pr.reason(timesteps=2)


# ---- classifier_integration_ex ----
#
# The model is a torch.nn.Linear(5, 2) initialised with seed 42 and fed
# torch.rand(1, 5) (also seed 42). With set_lower_bound=True, set_upper_bound=False,
# snap=1.0, threshold=0.5, this produces:
#   fraud(fraud_detector)     : [1.0, 1.0]
#   legitimate(fraud_detector): [0.0, 1.0]
# We inject those facts directly so the snapshot is reproducible without torch.

def example_classifier_integration():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True

    g = nx.DiGraph()
    g.add_node("AccountA", account=1)
    g.add_node("AccountB", account=1)
    g.add_node("AccountC", account=1)
    g.add_edge("AccountA", "AccountB", associated=1)
    g.add_edge("AccountB", "AccountC", associated=1)
    pr.load_graph(g)

    pr.add_fact(pr.Fact("fraud(fraud_detector) : [1.0,1.0]", "fraud_detector-fraud-fact", 0, 0))
    pr.add_fact(pr.Fact("legitimate(fraud_detector) : [0.0,1.0]", "fraud_detector-legitimate-fact", 0, 0))
    pr.add_fact(pr.Fact("suspicious_location(AccountA)", "transaction_fact"))

    pr.add_rule(pr.Rule(
        "requires_investigation(acc) <- account(acc), fraud(fraud_detector), suspicious_location(acc)",
        "investigation_rule",
    ))
    pr.add_rule(pr.Rule(
        "requires_investigation(y) <- requires_investigation(x), associated(x,y)",
        "propagation_rule",
    ))
    return pr.reason()


# ---- multiple_classifier_integration_ex ----
#
# Seed 44 produces (per the example's annotated comment):
#   fraud(fraud_detector)      : [1.0, 1.0]
#   legitimate(fraud_detector) : [0.0, 1.0]
#   high_risk(risk_evaluator)  : [1.0, 1.0]
#   low_risk(risk_evaluator)   : [0.0, 1.0]
# Rules use `fraud_detector(fraud)` / `risk_evaluator(high_risk)` -- which is
# predicate=fraud_detector with arg=fraud, NOT the facts we have. So the rules
# never fire and no derived atoms appear in the trace.

def example_multiple_classifier_integration():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True
    pr.settings.allow_ground_rules = True

    g = nx.DiGraph()
    g.add_node("AccountA")
    g.add_node("AccountB")
    g.add_node("AccountC")
    g.add_edge("AccountA", "AccountB", associated=1)
    g.add_edge("AccountB", "AccountC", associated=1)
    pr.load_graph(g)

    pr.add_fact(pr.Fact("fraud(fraud_detector) : [1.0,1.0]", "fraud_detector-fraud-fact", 0, 0))
    pr.add_fact(pr.Fact("legitimate(fraud_detector) : [0.0,1.0]", "fraud_detector-legit-fact", 0, 0))
    pr.add_fact(pr.Fact("suspicious_location(AccountA)", "transaction_fact"))
    pr.add_fact(pr.Fact("transaction(AccountA)", "transaction_link"))
    pr.add_fact(pr.Fact("account(AccountA)", "account_fact"))

    pr.add_rule(pr.Rule(
        "requires_investigation(acc) <- transaction(acc), suspicious_location(acc), fraud_detector(fraud)",
        "investigation_rule",
    ))
    pr.add_rule(pr.Rule(
        "requires_investigation(y) <- requires_investigation(x), associated(x,y)",
        "investigation_propagation_rule",
    ))
    interp = pr.reason()

    pr.add_fact(pr.Fact("high_risk(risk_evaluator) : [1.0,1.0]", "risk-hr-fact", 0, 0))
    pr.add_fact(pr.Fact("low_risk(risk_evaluator) : [0.0,1.0]", "risk-lr-fact", 0, 0))
    pr.add_rule(pr.Rule(
        "critical_action(acc) <- transaction(acc), suspicious_location(acc), fraud_detector(fraud), risk_evaluator(high_risk)",
        "critical_action_rule",
    ))
    pr.add_rule(pr.Rule(
        "critical_action(y) <- critical_action(x), associated(x,y)",
        "critical_propagation_rule",
    ))
    return pr.reason(again=True)


# ---- llm_generated_rules_ex ----
#
# We bypass the Claude API call. The rule the example aims to elicit is:
#   student_in_dept(X,Y) <-0 major_in(X,Z), in_department(Z,Y)
# (infer_edges=True). Tmax=2.

def example_llm_generated_rules():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.verbose = False
    pr.settings.atom_trace = True

    g = nx.DiGraph()
    g.add_edge("alice", "math", major_in=1)
    g.add_edge("bob", "math", major_in=1)
    g.add_edge("mary", "cs", major_in=1)
    g.add_edge("math", "math_dept", in_department=1)
    g.add_edge("cs", "cs_dept", in_department=1)
    pr.load_graph(g)

    pr.add_rule(pr.Rule(
        "student_in_dept(X,Y) <-0 major_in(X,Z), in_department(Z,Y)",
        name="student_in_dept_rule",
        infer_edges=True,
    ))
    return pr.reason(timesteps=2)


# ---- closed_world_pred_ex ----

def example_closed_world_pred():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True
    pr.settings.inconsistency_check = True

    g = nx.DiGraph()
    g.add_nodes_from(["cb_1", "cb_2", "l1", "l2"])
    g.add_edge("cb_1", "cb_2", stepFrom=1)
    g.add_edge("cb_1", "l1", hasLabel=1)
    g.add_edge("cb_2", "l2", hasLabel=1)
    pr.load_graph(g)

    pr.add_closed_world_predicate("hackerControl")
    pr.add_fact(pr.Fact("stepFrom(cb_1, cb_2)", "step_from_fact", 0, 1))
    pr.add_fact(pr.Fact("hackerControl(cb_1)", "hacker_control_initial_fact", 0, 0))

    pr.add_rule(pr.Rule("future(Y) <-1 stepFrom(X,Y), hackerControl(X)"))
    pr.add_rule(pr.Rule(
        "hackerControl(Y) <-1 hackerControl(X), hasLabel(X,L1), hasLabel(Y,L2), cond(L1, L2), stepFrom(X,Y)",
        "hacker-control-rule",
    ))
    pr.add_rule(pr.Rule(
        "inconsistent(Y) <- future(Y), ~hackerControl(Y), ~hackerControl(X)",
        "inconsistent_rule",
    ))
    return pr.reason(timesteps=2)


# ---- custom_threshold_ex ----

def example_custom_threshold():
    from pyreason import Threshold
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True

    g = nx.DiGraph()
    g.add_nodes_from(["TextMessage", "Zach", "Justin", "Michelle", "Amy"])
    g.add_edge("Zach", "TextMessage", HaveAccess=1)
    g.add_edge("Justin", "TextMessage", HaveAccess=1)
    g.add_edge("Michelle", "TextMessage", HaveAccess=1)
    g.add_edge("Amy", "TextMessage", HaveAccess=1)
    pr.load_graph(g)

    user_defined_thresholds = [
        Threshold("greater_equal", ("number", "total"), 1),
        Threshold("greater_equal", ("percent", "total"), 100),
    ]
    pr.add_rule(pr.Rule(
        "ViewedByAll(y) <- HaveAccess(x,y), Viewed(x)",
        "viewed_by_all_rule",
        custom_thresholds=user_defined_thresholds,
    ))
    pr.add_fact(pr.Fact("Viewed(Zach)", "seen-fact-zach", 0, 3))
    pr.add_fact(pr.Fact("Viewed(Justin)", "seen-fact-justin", 0, 3))
    pr.add_fact(pr.Fact("Viewed(Michelle)", "seen-fact-michelle", 1, 3))
    pr.add_fact(pr.Fact("Viewed(Amy)", "seen-fact-amy", 2, 3))
    return pr.reason(timesteps=3)


# ---- image_classifier_ex ----
#
# The ViT classifier (google/vit-base-patch16-224) deterministically maps each
# input image to a winning label among the seven allowed ones. The winners,
# captured by actually running the model, are:
#   Flamingo_1, Flamingo_2 -> flamingo
#   eagle_1,    eagle_2    -> baldeagle
#   fish_1,     fish_2     -> goldfish
#   shark_1,    shark_2    -> tigershark
#   shark_3               -> hammerhead
# We inject those as facts directly so the snapshot is reproducible without
# downloading / running the ViT.

_IMG_CLASSIFIER_WINNERS = {
    "Flamingo_1": "flamingo",
    "Flamingo_2": "flamingo",
    "eagle_1": "baldeagle",
    "eagle_2": "baldeagle",
    "fish_1": "goldfish",
    "fish_2": "goldfish",
    "shark_1": "tigershark",
    "shark_2": "tigershark",
    "shark_3": "hammerhead",
}


def example_image_classifier():
    pr.reset()
    pr.reset_rules()
    pr.reset_settings()
    pr.settings.atom_trace = True

    g = nx.DiGraph()
    pr.load_graph(g)

    pr.add_rule(pr.Rule("is_fish(x) <-0 goldfish(x)", "is_fish_rule"))
    pr.add_rule(pr.Rule("is_fish(x) <-0 tench(x)", "is_fish_rule"))
    pr.add_rule(pr.Rule("is_shark(x) <-0 tigershark(x)", "is_shark_rule"))
    pr.add_rule(pr.Rule("is_shark(x) <-0 hammerhead(x)", "is_shark_rule"))
    pr.add_rule(pr.Rule("is_shark(x) <-0 greatwhiteshark(x)", "is_shark_rule"))
    pr.add_rule(pr.Rule("is_scary(x) <-0 is_shark(x)", "is_scary_rule"))
    pr.add_rule(pr.Rule("likes_to_eat(y,x) <-0 is_shark(y), is_fish(x)", "likes_to_eat_rule", infer_edges=True))
    pr.add_rule(pr.Rule("is_flamingo(x) <-0 flamingo(x)", "is_flamingo_rule"))
    pr.add_rule(pr.Rule("is_bird(x) <-0 flamingo(x)", "is_bird_rule"))
    pr.add_rule(pr.Rule("is_eagle(x) <-0 baldeagle(x)", "is_eagle_rule"))
    pr.add_rule(pr.Rule("is_bird(x) <-0 baldeagle(x)", "is_bird_rule"))
    pr.add_rule(pr.Rule("can_fly(x) <-0 is_bird(x)", "can_fly_rule"))
    pr.add_rule(pr.Rule("likes_to_eat(y,x) <-0 is_flamingo(y), is_fish(x)", "likes_to_eat_rule", infer_edges=True))

    for image, label in _IMG_CLASSIFIER_WINNERS.items():
        pr.add_fact(pr.Fact(
            f"{label}({image}) : [1.0, 1.0]",
            f"{image}-{label}-fact",
            0, 0,
        ))

    return pr.reason()


EXAMPLES = {
    "basic_tutorial_ex": example_basic_tutorial,
    "advanced_graph_ex": example_advanced_graph,
    "text": example_text,
    "infer_edges_ex": example_infer_edges,
    "load_rules_facts_from_file": example_load_rules_facts,
    "classifier_integration_ex": example_classifier_integration,
    "multiple_classifier_integration_ex": example_multiple_classifier_integration,
    "llm_generated_rules_ex": example_llm_generated_rules,
    "closed_world_pred_ex": example_closed_world_pred,
    "custom_threshold_ex": example_custom_threshold,
    "image_classifier_ex": example_image_classifier,
}


def main():
    requested = sys.argv[1:] or sorted(EXAMPLES.keys())
    for name in requested:
        if name not in EXAMPLES:
            print(f"unknown example: {name}", file=sys.stderr)
            print(f"available: {', '.join(sorted(EXAMPLES.keys()))}", file=sys.stderr)
            sys.exit(1)
        print(f"running {name} ...")
        interp = EXAMPLES[name]()
        out = SNAPSHOTS_DIR / f"{name}.csv"
        dump_snapshot(interp, out)
        print(f"  wrote {out}")


if __name__ == "__main__":
    main()
