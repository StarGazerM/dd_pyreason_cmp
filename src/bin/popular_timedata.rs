//! Thin shim that runs the basic_tutorial port and prints CSV.

fn main() {
    let rows = dd_pyreason_cmp::examples::basic_tutorial::run();
    print!("{}", dd_pyreason_cmp::rows_to_csv(&rows));
}
