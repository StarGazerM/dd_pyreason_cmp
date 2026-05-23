#[test]
fn custom_threshold_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::custom_threshold::run();
    dd_pyreason_cmp::assert_matches_snapshot("custom_threshold_ex", rows);
}
