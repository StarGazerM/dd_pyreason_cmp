#[test]
fn multiple_classifier_integration_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::multiple_classifier_integration::run();
    dd_pyreason_cmp::assert_matches_snapshot("multiple_classifier_integration_ex", rows);
}
