extern crate self as runv8_host;

mod body;
mod console;
pub(crate) mod deadline;
pub mod diag_exit;
mod diag_log;
mod host_runtime;
mod json;
mod log_queue;
mod module;
mod net;
mod reason;
mod times;
mod types;
pub mod wire;
pub(crate) mod worker;
mod workers;

pub use types::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, Generation, TaskKey};

/// Starts the managed host process using its command-line environment.
pub fn run_host() -> std::io::Result<()> {
    host_runtime::run()
}
