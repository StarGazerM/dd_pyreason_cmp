//! Per-example DD ports of PyReason scenarios. Each submodule exposes
//! `pub fn run() -> Vec<crate::Row>` returning the materialized rows in the
//! canonical snapshot format. Thin binaries in `src/bin/` print them as CSV;
//! integration tests in `tests/` call them directly and diff against
//! `snapshots/*.csv`.

pub mod advanced_graph;
pub mod basic_tutorial;
pub mod classifier_integration;
pub mod closed_world_pred;
pub mod custom_threshold;
pub mod image_classifier;
pub mod infer_edges;
pub mod llm_generated_rules;
pub mod load_rules_facts;
pub mod multiple_classifier_integration;
