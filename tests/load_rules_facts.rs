#[test]
fn load_rules_facts_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::load_rules_facts::run();
    dd_pyreason_cmp::assert_matches_snapshot("load_rules_facts_from_file", rows);
}
