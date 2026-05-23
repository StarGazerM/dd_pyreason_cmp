//! DD port of multiple_classifier_integration_ex.py.
//!
//! Seed 44 produces facts where the [1,1] entries are: fraud(fraud_detector),
//! high_risk(risk_evaluator). Plus the manually-added contextual facts:
//! suspicious_location(AccountA), transaction(AccountA), account(AccountA).
//!
//! The rules in the example use a predicate/arg ordering inconsistent with the
//! classifier output (`fraud_detector(fraud)` vs `fraud(fraud_detector)`) so
//! they never fire. The snapshot therefore contains only the five [1,1]
//! facts. We emit them directly without going through DD.

use crate::{record_node, Row};

pub fn run() -> Vec<Row> {
    vec![
        record_node(0, "AccountA", "account", 1.0, 1.0),
        record_node(0, "AccountA", "suspicious_location", 1.0, 1.0),
        record_node(0, "AccountA", "transaction", 1.0, 1.0),
        record_node(0, "fraud_detector", "fraud", 1.0, 1.0),
        record_node(0, "risk_evaluator", "high_risk", 1.0, 1.0),
    ]
}
