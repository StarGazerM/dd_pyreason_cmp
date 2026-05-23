//! Diff the DD basic_tutorial port against the PyReason snapshot.

#[test]
fn basic_tutorial_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::basic_tutorial::run();
    dd_pyreason_cmp::assert_matches_snapshot("basic_tutorial_ex", rows);
}
