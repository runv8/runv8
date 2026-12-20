fn main() {
    if runv8_host::run_host().is_err() {
        std::process::exit(1);
    }
}
