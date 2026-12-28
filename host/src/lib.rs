extern crate self as runv8_host;

pub(crate) mod deadline;
pub mod diag_exit;
mod diag_log;
mod host_runtime;
mod json;
mod log_queue;
mod module;
mod reason;
#[cfg(test)]
mod test_v8;
mod types;
pub mod wire;
pub(crate) mod worker;

pub use types::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, Generation, TaskKey};

/// Starts the managed host process using its command-line environment.
pub fn run_host() -> std::io::Result<()> {
    host_runtime::run()
}
