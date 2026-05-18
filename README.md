# dd_pyreason_cmp

Apples-to-apples comparison of PyReason's timestamped reasoning vs.
differential-dataflow (DD).

This directory is its **own git repo**, deliberately nested inside the
PyReason checkout but kept separate from it so changes here don't pollute
PyReason's git status. PyReason's `.gitignore` has an entry for
`dd_pyreason_cmp/`.

## What's compared

PyReason example reproduced: `examples/basic_tutorial_ex.py`.

Rule:
```
popular(x) <-1 popular(y), Friends(x,y), owns(y,z), owns(x,z)
```
Fact: `popular(Mary)` over `t ∈ [0,2]`, non-persistent mode, tmax=2.

PyReason output (per-timestep):
- t=0: {Mary}
- t=1: {Mary, Justin}
- t=2: {Mary, Justin, John}

## Two DD encodings

### 1. `src/popular_timedata.rs` — time-as-data (recommended)

PyReason's clock `t` is carried as a regular data column. The temporal rule
becomes pure recursive Datalog inside a single `iterate()`:

```
popular(x, t+1) :- popular(y, t), Friends(x,y), owns(y,z), owns(x,z), t<tmax
```

Run:
```
cargo run --bin popular_timedata
```
Output (matches PyReason after bucketing by `t`):
```
("Mary",0) ("Mary",1) ("Mary",2) ("Justin",1) ("Justin",2) ("John",2)
```

### 2. `src/popular_ddtime.rs` — DD logical time == PyReason clock

Inserts seeds at DD timestamps 0,1,2 and manually pushes derived tuples back
into the input handle at the next DD timestamp. Works, but it's an external
driver loop calling DD, not a DD circuit — DD has no `delay` / `z^-1`
primitive. This is exactly where DBSP would be more natural (z^-1 is a
first-class DBSP circuit element).

Run:
```
cargo run --bin popular_ddtime
```

## Findings

DD with time-as-data covers all of PyReason's pure timestamped reasoning
(temporal shift `<-Δ`, fact intervals, `delta_t=0` intra-timestep fixed
points, `tmax`, edge inference, static atoms). Interval bounds, annotation
functions, and closed-world negation are orthogonal — both DD and DBSP
need custom monotone aggregates for those.

The one place DBSP wins over DD: making DD's runtime clock literally be the
PyReason clock. DBSP's `z^-1` makes that structural; DD requires either an
external driver loop or folding time into data.

## Dependencies

`Cargo.toml` references the local DD checkout at
`/home/stargazermiao/workspace/differential-dataflow/differential-dataflow`.
Adjust the path if you move things.
