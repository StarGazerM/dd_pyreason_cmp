//! Shared utilities for comparing DD outputs to PyReason snapshots.
//!
//! The canonical snapshot format is a CSV produced by
//! `scripts/generate_snapshots.py` with columns
//! `kind,t,c1,c2,predicate,lower,upper`.
//! `kind` is "node" or "edge". For nodes, `c2` is empty; for edges, c1/c2 are
//! source/target. Rows are sorted lexicographically. Lower/upper are decimal
//! `f64`s.
//!
//! DD ports emit `Row` records via `record_node` / `record_edge` and then call
//! `assert_matches_snapshot(name, rows)` to diff against
//! `snapshots/<name>.csv` with 1e-9 absolute tolerance on bounds.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

pub mod examples;

pub const BOUND_TOLERANCE: f64 = 1e-9;

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub kind: Kind,
    pub t: u32,
    pub c1: String,
    pub c2: String, // empty for nodes
    pub predicate: String,
    pub lower: f64,
    pub upper: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    Node,
    Edge,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Node => "node",
            Kind::Edge => "edge",
        }
    }

    fn parse(s: &str) -> Option<Kind> {
        match s {
            "node" => Some(Kind::Node),
            "edge" => Some(Kind::Edge),
            _ => None,
        }
    }
}

pub fn record_node(t: u32, comp: &str, predicate: &str, lower: f64, upper: f64) -> Row {
    Row {
        kind: Kind::Node,
        t,
        c1: comp.to_string(),
        c2: String::new(),
        predicate: predicate.to_string(),
        lower,
        upper,
    }
}

pub fn record_edge(t: u32, src: &str, tgt: &str, predicate: &str, lower: f64, upper: f64) -> Row {
    Row {
        kind: Kind::Edge,
        t,
        c1: src.to_string(),
        c2: tgt.to_string(),
        predicate: predicate.to_string(),
        lower,
        upper,
    }
}

/// Key that ignores numeric values; used for matching DD and snapshot rows
/// before checking bound tolerance.
fn key(r: &Row) -> (Kind, u32, String, String, String) {
    (r.kind, r.t, r.c1.clone(), r.c2.clone(), r.predicate.clone())
}

fn snapshot_path(name: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("snapshots");
    p.push(format!("{}.csv", name));
    p
}

pub fn read_snapshot(name: &str) -> Vec<Row> {
    let path = snapshot_path(name);
    let f = File::open(&path)
        .unwrap_or_else(|e| panic!("opening snapshot {:?}: {}", path, e));
    let mut rows = Vec::new();
    let mut lines = BufReader::new(f).lines();
    // Skip header
    lines.next();
    for (i, line) in lines.enumerate() {
        let line = line.unwrap_or_else(|e| panic!("reading {:?} line {}: {}", path, i + 2, e));
        let fields: Vec<&str> = line.split(',').collect();
        if fields.len() != 7 {
            panic!("{:?} line {}: expected 7 fields, got {}: {:?}", path, i + 2, fields.len(), line);
        }
        let kind = Kind::parse(fields[0])
            .unwrap_or_else(|| panic!("{:?} line {}: bad kind {:?}", path, i + 2, fields[0]));
        let t: u32 = fields[1].parse().unwrap();
        let lower: f64 = fields[5].parse().unwrap();
        let upper: f64 = fields[6].parse().unwrap();
        rows.push(Row {
            kind,
            t,
            c1: fields[2].to_string(),
            c2: fields[3].to_string(),
            predicate: fields[4].to_string(),
            lower,
            upper,
        });
    }
    rows
}

/// Compare DD output to a stored snapshot. Pretty-prints all mismatches and
/// panics if any are found. Use from a `#[test]`.
pub fn assert_matches_snapshot(name: &str, dd_rows: Vec<Row>) {
    let expected = read_snapshot(name);

    let mut expected_map: BTreeMap<_, &Row> = BTreeMap::new();
    for r in &expected {
        expected_map.insert(key(r), r);
    }
    let mut actual_map: BTreeMap<_, &Row> = BTreeMap::new();
    for r in &dd_rows {
        if let Some(prev) = actual_map.insert(key(r), r) {
            panic!(
                "DD emitted duplicate row for key {:?}: first={:?} second={:?}",
                key(r),
                prev,
                r,
            );
        }
    }

    let mut missing = Vec::new();
    let mut extra = Vec::new();
    let mut bound_diff = Vec::new();

    for (k, exp) in &expected_map {
        match actual_map.get(k) {
            None => missing.push(*exp),
            Some(act) => {
                if (act.lower - exp.lower).abs() > BOUND_TOLERANCE
                    || (act.upper - exp.upper).abs() > BOUND_TOLERANCE
                {
                    bound_diff.push((*exp, *act));
                }
            }
        }
    }
    for (k, act) in &actual_map {
        if !expected_map.contains_key(k) {
            extra.push(*act);
        }
    }

    if missing.is_empty() && extra.is_empty() && bound_diff.is_empty() {
        return;
    }

    let mut msg = String::new();
    if !missing.is_empty() {
        msg.push_str(&format!("\nMISSING from DD output ({}):\n", missing.len()));
        for r in &missing {
            msg.push_str(&format!("  {}\n", format_row(r)));
        }
    }
    if !extra.is_empty() {
        msg.push_str(&format!("\nEXTRA in DD output ({}):\n", extra.len()));
        for r in &extra {
            msg.push_str(&format!("  {}\n", format_row(r)));
        }
    }
    if !bound_diff.is_empty() {
        msg.push_str(&format!("\nBOUND MISMATCH ({}):\n", bound_diff.len()));
        for (exp, act) in &bound_diff {
            msg.push_str(&format!(
                "  {} expected=[{},{}] actual=[{},{}]\n",
                format_key(exp),
                exp.lower,
                exp.upper,
                act.lower,
                act.upper,
            ));
        }
    }
    panic!(
        "DD output does not match snapshot '{}':{}",
        name, msg
    );
}

fn format_row(r: &Row) -> String {
    format!(
        "{} t={} {}{} {} [{},{}]",
        r.kind.as_str(),
        r.t,
        r.c1,
        if r.kind == Kind::Edge { format!("->{}", r.c2) } else { String::new() },
        r.predicate,
        r.lower,
        r.upper,
    )
}

fn format_key(r: &Row) -> String {
    format!(
        "{} t={} {}{} {}",
        r.kind.as_str(),
        r.t,
        r.c1,
        if r.kind == Kind::Edge { format!("->{}", r.c2) } else { String::new() },
        r.predicate,
    )
}

/// Generate one row per timestep in [0, tmax] for each (component, predicate)
/// where the predicate has been derived (lower > 0 OR explicit assertion). DD
/// ports typically build a Vec<Row> incrementally during inspection.
pub fn rows_to_csv(rows: &[Row]) -> String {
    let mut out = String::from("kind,t,c1,c2,predicate,lower,upper\n");
    let mut sorted: Vec<&Row> = rows.iter().collect();
    sorted.sort_by(|a, b| {
        (a.kind.as_str(), a.t, &a.c1, &a.c2, &a.predicate).cmp(&(
            b.kind.as_str(),
            b.t,
            &b.c1,
            &b.c2,
            &b.predicate,
        ))
    });
    for r in sorted {
        out.push_str(&format!(
            "{},{},{},{},{},{},{}\n",
            r.kind.as_str(),
            r.t,
            r.c1,
            r.c2,
            r.predicate,
            r.lower,
            r.upper,
        ));
    }
    out
}

#[allow(unused_imports)]
fn _unused_warning_silencer(_: &Path) {}
