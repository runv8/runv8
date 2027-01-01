//! Selecting and running the next turn of a waiting invocation.

use std::time::Instant;

use runv8_execution::schedule::{arrival_boundary, body_precedes, can_run_arrival};

pub enum Due<N, T, B> {
    Arrival { item: N, cutoff: Option<Instant> },
    Timer(T),
    Body(B),
    Idle,
}

/// Reads the ready body after checking the oldest arrival against the current timer. The
/// worker provides its own candidates and takes the selected work from its inbox.
pub fn next_due<N, T, B>(
    arrival: Option<N>,
    timer: Option<(Instant, T)>,
    arrival_times: impl FnOnce(&N) -> (Instant, Option<Instant>),
    ready_body: impl FnOnce() -> Option<(Instant, B)>,
) -> Due<N, T, B> {
    let timer_at = timer.as_ref().map(|&(at, _)| at);
    let arrived = arrival.and_then(|item| {
        let (at, abort_cutoff) = arrival_times(&item);
        can_run_arrival(at, abort_cutoff, timer_at).then_some((at, item, abort_cutoff))
    });
    let body = ready_body();
    let ordinary_at = arrived.as_ref().map(|&(at, _, _)| at).or(timer_at);
    let body_at = body.as_ref().map(|&(at, _)| at);
    if let Some((_, item)) = body.filter(|(at, _)| body_precedes(*at, ordinary_at)) {
        Due::Body(item)
    } else if let Some((_, item, abort_cutoff)) = arrived {
        Due::Arrival {
            item,
            cutoff: arrival_boundary(abort_cutoff, body_at),
        }
    } else if let Some((_, item)) = timer {
        Due::Timer(item)
    } else {
        Due::Idle
    }
}

/// A worker with a prepared turn runs it. With no execution budget left, it ends the task as
/// for a turn past its deadline. Only actual entry retains an abort-timer tie.
pub fn run<W, P, R>(
    worker: &mut W,
    prepared: Option<P>,
    abort_tie: Option<Instant>,
    turn: impl FnOnce(&mut W, P) -> R,
    expire: impl FnOnce(&mut W) -> R,
) -> (R, Option<Instant>) {
    match prepared {
        Some(prepared) => (turn(worker, prepared), abort_tie),
        None => (expire(worker), None),
    }
}
