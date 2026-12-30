//! Links `report_nothing` of `src/worker.rs` in place of the runtime function through which V8
//! reports what a queued job throws past every handler. The Host does not use that report.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!(
        "cargo::rustc-link-arg-bins=-Wl,--wrap=_ZN2v88internal34Runtime_ReportMessageFromMicrotaskEiPmPNS0_7IsolateE"
    );
}
