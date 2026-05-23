# dd_pyreason_cmp

Apples-to-apples comparison of PyReason's timestamped reasoning vs.
differential-dataflow (DD). Each port has a unit test that diffs DD's output
against a PyReason-generated snapshot.

## PyReason dependency

This repo's snapshots and tests are **pinned to a specific PyReason source
tree**. The committed `snapshots/*.csv` were produced by running PyReason at
the commit recorded in `PYREASON_COMMIT.txt`:

> `e1a94af33e1f9d925c9df8284113dd0e14fe8a73` — https://github.com/lab-v2/pyreason

To regenerate snapshots, `scripts/generate_snapshots.py` needs to find that
PyReason source. Resolution order:

1. `PYREASON_PATH=/path/to/pyreason python3 scripts/generate_snapshots.py`
   — explicit path wins.
2. Otherwise the script assumes the **default layout** where this repo lives
   nested as `<pyreason_checkout>/dd_pyreason_cmp/` and resolves `..` from
   the dd_pyreason_cmp root. PyReason's `.gitignore` already has an entry for
   `dd_pyreason_cmp/` to support this layout.
3. Falls back to pip-installed PyReason with a warning (may diverge — don't
   rely on this for snapshot regeneration).

**`cargo test` does NOT require PyReason** — it only diffs DD output against
the committed `snapshots/*.csv`. So consumers running just the Rust tests
can clone this repo standalone.

## Quickstart

```bash
# Default layout (this repo nested in pyreason checkout):
cd /path/to/pyreason && git clone <this repo> dd_pyreason_cmp
cd dd_pyreason_cmp

# 1. Re-generate snapshots from PyReason (only needed if examples change)
python3 scripts/generate_snapshots.py

# 2. Run all DD ports + diff against snapshots
cargo test
```

Standalone (Rust-only):
```bash
git clone <this repo>
cd dd_pyreason_cmp
cargo test
```

A single port can be regenerated:

```bash
python3 scripts/generate_snapshots.py basic_tutorial_ex
cargo test --test basic_tutorial
```

## Architecture

```
src/
  lib.rs                                shared comparison utilities
  examples/<name>.rs                    DD port -- `pub fn run() -> Vec<Row>`
  bin/<name>.rs                         thin CLI shim that prints CSV
tests/
  <name>.rs                             integration test diffing DD vs snapshot
scripts/
  generate_snapshots.py                 runs PyReason for each example, dumps CSV
snapshots/
  <example_name>.csv                    expected (kind, t, c1, c2, predicate, lower, upper)
```

The comparison tolerance is `1e-9` absolute on lower/upper bounds. Snapshots
contain only consistent atoms (PyReason's `consistent=True` rows) and use the
latest value per `(timestep, component, predicate)` -- matching what
`pr.filter_and_sort_{nodes,edges}` exposes to user code.

## What's covered

11 of 17 PyReason example files have a passing DD port with byte-identical
predicate sets and 1e-9-tolerant bounds:

| # | Example | DD module | Notes |
|---|---|---|---|
| 1 | `basic_tutorial_ex.py` | `basic_tutorial` | popular-spread (temporal recursive Datalog) |
| 2 | `advanced_graph_ex.py` | `advanced_graph` | multi-rule chain + edge-existence constraint |
| 3 | `text.py` | `advanced_graph::run_text` | same as #2 with `tmax=10` |
| 4 | `infer_edges_ex.py` | `infer_edges` | `infer_edges=True` rule |
| 5 | `load_rules_facts_from_file/` | `load_rules_facts` | facts/rules loaded from CSV, two-rule chain |
| 6 | `classifier_integration_ex.py` | `classifier_integration` | classifier-fed facts + propagation |
| 7 | `multiple_classifier_integration_ex.py` | `multiple_classifier_integration` | two classifiers, `reason(again=True)` |
| 8 | `image_classifier_ex.py` | `image_classifier` | HuggingFace ViT (`google/vit-base-patch16-224`) winners captured offline, 13 rules + edge inference |
| 9 | `llm_generated_rules_ex.py` | `llm_generated_rules` | LLM bypassed; generated rule hardcoded |
| 10 | `closed_world_pred_ex.py` | `closed_world_pred` | closed-world predicate + negation |
| 11 | `custom_threshold_ex.py` | `custom_threshold` | `(percent, total) >= 100%` threshold |

## What's skipped (and why)

| Example | Skip reason |
|---|---|
| `inconsistency_example.py` | G1: PyReason's inconsistency-triggered "reset to `[0,1]` + mark static permanently" is non-monotone in the value lattice and history-dependent. DD's retraction model doesn't natively express the sticky-static behavior. |
| `cybersecurity_inconsistency_ex.py` | Same as above. |
| `counterfactual_tutorial_ex.py` | Baseline run itself triggers G1 (dev_server's `patch_confidence` collapses to `[0,1]` due to rule-vs-fact conflict). Counterfactual mechanism (fact retraction, graph edits) is DD-native; the blocker is G1 in the baseline. |
| `temporal_classifier_ex.py` | Uses a background `threading.Thread` polling every 0.5s wall-clock + main loop with `time.sleep(5)`. Output depends on real-time scheduling, not deterministic enough for snapshot comparison. Same reasoning machinery as `classifier_integration_ex`. |
| `weather_temporal_classifier_ex.py` | Same as above. |
| `annotation_function_ex.py` | Upstream example is broken: `pr.Fact('A : [.1, 1]')` raises `ValueError: Missing opening parenthesis in fact` because the parser requires `predicate(component)` syntax. The commented-out `average_annotation_function` uses correct syntax but is never invoked. |
| `natural_language_to_pyreason_ex.py` | Doesn't call `pr.reason()` -- only LLM-driven rule extraction and syntax validation. No reasoning output to diff. |

## Implementation notes

### Time-as-data encoding

PyReason's logical clock `t` is carried as a regular data column in DD. The
temporal-shift operator `<-N` becomes `t -> t+N` inside a recursive
`iterate()`. DD's own logical timestamps are used only for incremental-update
bookkeeping; all reasoning happens at DD time 0.

### Non-persistent mode

PyReason resets non-static atoms to `[0,1]` (top) at the start of each new
timestep. In DD time-as-data, this is naturally expressed: an atom
`(p, args, t)` only depends on inputs scoped to `t` (or static atoms, which
carry no `t`).

### Graph-attribute static atoms

PyReason treats edge labels (e.g. `friends=1`, `owns_car=1`) as static atoms
that are true at every timestep. In DD these are static input collections
that never get filtered by `t`.

### Edge-existence constraint

Rules without `infer_edges=True` only fire for `(x, y)` pairs that already
exist as edges in the graph. DD ports model this with an explicit join
against the existing-edges collection.

### Closed-world / negation

For closed-world predicates we use the explicit-set + antijoin pattern:
`{all_nodes} - {nodes_with_predicate}` at the end of each fixed point.

## Pre-existing binaries

Two binaries pre-date the test harness and remain available:

- `cargo run --bin popular_timedata` -- runs the `basic_tutorial` port and
  prints CSV to stdout. Useful for manual inspection or piping into a diff.
- `cargo run --bin popular_ddtime` -- alternate encoding where DD's own
  logical clock is treated as the PyReason clock. Demonstrates that DD does
  not have a `delay`/`z^-1` primitive; an external driver loop is required
  to push derived tuples back as input at the next DD timestamp. DBSP's
  `z^-1` would replace this with a structural circuit element. Not used by
  tests.

## Dependencies

`Cargo.toml` references a local DD checkout at
`/home/stargazermiao/workspace/differential-dataflow/differential-dataflow`.
Adjust the path if you move things.

Python harness needs `pyreason` importable from the parent directory
(automatic via `sys.path.insert(0, parent)` in `generate_snapshots.py`) plus
`networkx`.
