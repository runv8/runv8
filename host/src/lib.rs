extern crate self as runv8_host;

use std::io;

mod adapters;
mod driver;

pub use adapters::control::types::{
    DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, Generation, TaskKey,
};
pub use adapters::control::wire;
pub use adapters::logs::diag_exit;

/// Implementation name reported by `--version`.
const HOST_IMPLEMENTATION: &str = "runv8-host-rust";

fn print_version() -> io::Result<()> {
    use std::io::Write as _;
    let line = serde_json::json!({
        "implementation": HOST_IMPLEMENTATION,
        "version": diag_exit::build_id(),
        // V8 appends the embedder tag ("15.8.62.23-rusty"); the engine
        // version is the numeric part. The rusty_v8 crate is pinned in Cargo.
        "v8": v8::V8::get_version().split('-').next().unwrap_or_default(),
    });
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

/// Starts the managed host process using its command-line environment.
pub fn run_host() -> io::Result<()> {
    use crate::adapters::logs::diag_exit::Exit;
    use crate::adapters::logs::diag_log::{Event, Writer};
    let mut args = std::env::args_os().skip(1).peekable();
    let options = if args.peek().is_some_and(|first| first == "--version") {
        if args.nth(1).is_none() {
            return print_version().inspect_err(|error| {
                let log = Writer::start(io::stderr());
                log.emit(Event::Exit(Exit::from_error(error)));
                log.close(false);
            });
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--version takes no other arguments",
        ))
    } else {
        adapters::settings::startup::parse_startup_args(args)
    };
    let log = Writer::with_debug(
        io::stderr(),
        options.as_ref().is_ok_and(|options| options.debug),
    );
    let result = options
        .inspect_err(|_| log.emit(Event::ConfigRefused))
        .and_then(|options| driver::host_runtime::run_managed(options, &log));
    match &result {
        Ok(()) => log.emit(Event::Stop),
        Err(error) => log.emit(Event::Exit(Exit::from_error(error))),
    }
    log.close(result.is_ok());
    result
}
