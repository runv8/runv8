//! Links `report_nothing` of `src/worker.rs` in place of the runtime function through which V8
//! reports what a queued job throws past every handler. The Host does not use that report.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!(
        "cargo::rustc-link-arg-bins=-Wl,--wrap=_ZN2v88internal34Runtime_ReportMessageFromMicrotaskEiPmPNS0_7IsolateE"
    );

    let sphlib = "vendor/sphlib/c";
    let wrapper = "src/workers/crypto_sphlib.c";
    println!("cargo::rerun-if-changed={sphlib}");
    println!("cargo::rerun-if-changed={wrapper}");
    cc::Build::new()
        // sphlib encodes and decodes byte buffers through integer pointer casts.
        .flag("-fno-strict-aliasing")
        .define("SPH_UNALIGNED", "0")
        .include(sphlib)
        .files(["sha1.c", "sha2.c", "sha2big.c"].map(|name| format!("{sphlib}/{name}")))
        .file(wrapper)
        .compile("runv8_sphlib");
}
