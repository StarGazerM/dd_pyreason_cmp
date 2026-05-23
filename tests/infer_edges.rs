#[test]
fn infer_edges_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::infer_edges::run();
    dd_pyreason_cmp::assert_matches_snapshot("infer_edges_ex", rows);
}
