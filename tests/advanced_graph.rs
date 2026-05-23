//! Diff DD advanced_graph port against PyReason snapshot.

#[test]
fn advanced_graph_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::advanced_graph::run();
    dd_pyreason_cmp::assert_matches_snapshot("advanced_graph_ex", rows);
}

#[test]
fn text_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::advanced_graph::run_text();
    dd_pyreason_cmp::assert_matches_snapshot("text", rows);
}
