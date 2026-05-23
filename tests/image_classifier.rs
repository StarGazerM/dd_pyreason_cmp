#[test]
fn image_classifier_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::image_classifier::run();
    dd_pyreason_cmp::assert_matches_snapshot("image_classifier_ex", rows);
}
