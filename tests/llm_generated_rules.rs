#[test]
fn llm_generated_rules_matches_pyreason() {
    let rows = dd_pyreason_cmp::examples::llm_generated_rules::run();
    dd_pyreason_cmp::assert_matches_snapshot("llm_generated_rules_ex", rows);
}
