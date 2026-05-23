#[test]
fn closed_world_pred_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::closed_world_pred::run();
    dd_pyreason_cmp::assert_matches_snapshot("closed_world_pred_ex", rows);
}
