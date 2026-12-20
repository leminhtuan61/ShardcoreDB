//! OverkillDB server binary.
//!
//! Week 0 only ships the benchmark harness (see `bench/`); the server itself
//! starts in week 1–2 of `PLAN.md`. This crate exists so the workspace and CI
//! are in place before any real code lands.

fn main() {
    eprintln!(
        "overkilldb {}: server not implemented yet (see PLAN.md, week 1-2)",
        env!("CARGO_PKG_VERSION")
    );
    std::process::exit(1);
}
