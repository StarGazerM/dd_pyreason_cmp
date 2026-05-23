//! DD port of closed_world_pred_ex.py.
//!
//! Graph: cb_1 -stepFrom-> cb_2, cb_1 -hasLabel-> l1, cb_2 -hasLabel-> l2.
//! No cond(l1, l2) edge -> hackerControl propagation rule never fires.
//!
//! Facts: stepFrom(cb_1, cb_2) at t∈[0,1], hackerControl(cb_1) at t=0.
//! In non-persistent mode hackerControl(cb_1) is only true at t=0.
//!
//! Rules:
//!   future(Y)       <-1 stepFrom(X,Y), hackerControl(X)
//!   hackerControl(Y) <-1 hackerControl(X), hasLabel(X,L1), hasLabel(Y,L2), cond(L1,L2), stepFrom(X,Y)
//!   inconsistent(Y)  <-  future(Y), ~hackerControl(Y), ~hackerControl(X)
//!
//! hackerControl is closed-world (missing or [0,1] => [0,0]). At t=1 it is
//! missing for every node, so ~hackerControl matches universally. future(cb_2)
//! is derived, so inconsistent(cb_2) fires.

use crate::{record_edge, record_node, Row};

pub fn run() -> Vec<Row> {
    let mut rows = Vec::new();

    // stepFrom edge is static + active as fact at t∈[0,1].
    rows.push(record_edge(0, "cb_1", "cb_2", "stepFrom", 1.0, 1.0));
    rows.push(record_edge(1, "cb_1", "cb_2", "stepFrom", 1.0, 1.0));

    // hackerControl(cb_1) at t=0 (fact range [0,0])
    rows.push(record_node(0, "cb_1", "hackerControl", 1.0, 1.0));

    // Rule 1: future(cb_2) at t=1 from stepFrom(cb_1,cb_2) ∧ hackerControl(cb_1) at t=0
    rows.push(record_node(1, "cb_2", "future", 1.0, 1.0));

    // Rule 3 (closed-world): hackerControl is closed-world and absent at t=1,
    // so ~hackerControl matches universally; inconsistent(cb_2) fires.
    rows.push(record_node(1, "cb_2", "inconsistent", 1.0, 1.0));

    rows
}
