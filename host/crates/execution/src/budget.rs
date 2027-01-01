//! Time and capacity budgets supplied by the caller.

use std::time::{Duration, Instant};

/// Initialization may use less than its full budget if the caller's deadline is sooner.
#[inline]
pub fn initialization_deadline(entry: Instant, caller: Instant, budget: Duration) -> Instant {
    entry
        .checked_add(budget)
        .map_or(caller, |own| caller.min(own))
}

/// A call can start only with its full run budget left. Cutting it short would end the task
/// and the calls waiting behind it because this one had waited.
#[inline]
pub fn invoke_deadline(entry: Instant, caller: Instant, budget: Duration) -> Option<Instant> {
    let deadline = entry + budget;
    (deadline <= caller).then_some(deadline)
}

#[inline]
pub fn answer_deadline(entry: Instant, budget: Duration) -> Instant {
    entry + budget
}

#[inline]
pub fn remaining_run_time(budget: Duration, used: Duration) -> Duration {
    budget.saturating_sub(used)
}

/// One task's resulting usage must fit within the room currently free across tasks.
#[inline]
pub fn fits(limit: usize, held: usize, task_held: usize, added: usize) -> bool {
    task_held + added <= limit - held
}

/// Try to set aside room in page increments up to the output limit.
#[inline]
pub fn preferred_output_capacity(length: usize, page_size: Option<usize>, limit: usize) -> usize {
    page_size
        .and_then(|page| length.div_ceil(page).checked_mul(page))
        .unwrap_or(length)
        .min(limit)
}
