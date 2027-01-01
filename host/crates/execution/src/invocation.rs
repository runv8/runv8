//! How a deadline, cancellation, or stop settles an execution.

use std::time::Instant;

// Discriminants stored in the driver's atomic outcome.
pub const ACTIVE: u8 = 0;
pub const COMPLETED: u8 = 1;
pub const TIMED_OUT: u8 = 2;
pub const KILLED: u8 = 3;
pub const CANCELLED: u8 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Completed,
    TimedOut,
    Killed,
    AlreadyFinished,
    Cancelled,
}

#[inline]
pub fn previous_outcome(state: u8) -> ExecutionOutcome {
    match state {
        TIMED_OUT => ExecutionOutcome::TimedOut,
        KILLED => ExecutionOutcome::Killed,
        CANCELLED => ExecutionOutcome::Cancelled,
        _ => ExecutionOutcome::AlreadyFinished,
    }
}

pub enum Finish {
    Complete,
    Cancel,
    Timeout,
    AlreadyDecided(ExecutionOutcome),
}

/// The state checks are read in order within the driver's existing registry hold.
pub fn finish(
    state: u8,
    cancelled_before_entry: impl FnOnce() -> bool,
    can_timeout: impl FnOnce() -> bool,
    completion: Instant,
    now: Instant,
    deadline: Instant,
) -> Finish {
    if state != ACTIVE {
        return Finish::AlreadyDecided(previous_outcome(state));
    }
    if cancelled_before_entry() || !can_timeout() {
        Finish::Cancel
    } else if completion.max(now) >= deadline {
        Finish::Timeout
    } else {
        Finish::Complete
    }
}

pub enum Interrupt {
    Kill,
    Timeout,
    AlreadyDecided(ExecutionOutcome),
}

/// If an entered run is due, timeout wins. A call cancelled before entry ran nothing.
pub fn interrupt(
    state: u8,
    can_timeout: impl FnOnce() -> bool,
    deadline_reached: impl FnOnce() -> bool,
    cancelled_before_entry: impl FnOnce() -> bool,
) -> Interrupt {
    if state != ACTIVE {
        return Interrupt::AlreadyDecided(previous_outcome(state));
    }
    if can_timeout() && deadline_reached() {
        Interrupt::Timeout
    } else if cancelled_before_entry() {
        Interrupt::AlreadyDecided(ExecutionOutcome::Cancelled)
    } else {
        Interrupt::Kill
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Unanswered {
    Terminating,
    TooLong,
    ConnectionClosed,
}

/// Why an already-discarded call will have no answer from its module.
pub fn unanswered(killed: bool, deadline_reached: impl FnOnce() -> bool) -> Unanswered {
    if killed {
        Unanswered::Terminating
    } else if deadline_reached() {
        Unanswered::TooLong
    } else {
        Unanswered::ConnectionClosed
    }
}
