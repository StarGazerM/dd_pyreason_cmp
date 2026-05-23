//! DD port of llm_generated_rules_ex.py.
//!
//! The LLM is asked to produce a single rule deriving student-department:
//!   student_in_dept(X, Y) <-0 major_in(X, Z), in_department(Z, Y)   [infer_edges=True]
//!
//! Static graph edges (all timesteps): major_in {alice/bob -> math, mary -> cs}
//! and in_department {math -> math_dept, cs -> cs_dept}.
//!
//! PyReason converges at t=0 (no fact changes after the initial firing).

use crate::{record_edge, Row};

pub fn run() -> Vec<Row> {
    let major_in = [("alice", "math"), ("bob", "math"), ("mary", "cs")];
    let in_dept = [("math", "math_dept"), ("cs", "cs_dept")];

    let mut rows = Vec::new();
    for (student, major) in major_in.iter() {
        for (m2, dept) in in_dept.iter() {
            if major == m2 {
                rows.push(record_edge(0, student, dept, "student_in_dept", 1.0, 1.0));
            }
        }
    }
    rows
}
