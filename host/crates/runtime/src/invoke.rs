//! Entering the first turn of a scheduled invocation.

use std::time::{Duration, Instant};

use runv8_execution::budget::invoke_deadline;

pub trait StartGate<T> {
    fn is_cancelled(&self) -> bool;
    fn publish(&self, token: &T) -> bool;
    fn begin_entry(&self) -> bool;
    fn is_kill_pending(&self) -> bool;
}

pub enum Entry<T> {
    Ready { token: T, entry_time: Instant },
    Rejected { token: T, killed: bool },
}

pub enum EntryError<E> {
    Deadline,
    InvalidSequence,
    GetHandle(E),
}

/// The caller holds lifecycle and scheduler synchronization throughout this procedure. The
/// gate and registry remain responsible for atomically publishing and entering the token.
pub fn enter<H, T, E>(
    caller_deadline: Instant,
    sequence: u64,
    gate: &impl StartGate<T>,
    get_handle: impl FnOnce() -> Result<H, E>,
    run_time: impl FnOnce() -> Duration,
    arm: impl FnOnce(H, Instant) -> T,
) -> Result<Entry<T>, EntryError<E>> {
    // A later kill is carried out by the cancelled call's reserved destruction.
    if gate.is_cancelled() {
        return Err(EntryError::Deadline);
    }
    if sequence == 0 {
        return Err(EntryError::InvalidSequence);
    }
    if Instant::now() >= caller_deadline {
        return Err(EntryError::Deadline);
    }
    let handle = get_handle().map_err(EntryError::GetHandle)?;
    let entry_time = Instant::now();
    let deadline =
        invoke_deadline(entry_time, caller_deadline, run_time()).ok_or(EntryError::Deadline)?;
    let token = arm(handle, deadline);
    let published = gate.publish(&token);
    if published && gate.begin_entry() {
        Ok(Entry::Ready { token, entry_time })
    } else {
        Ok(Entry::Rejected {
            token,
            killed: gate.is_kill_pending(),
        })
    }
}
