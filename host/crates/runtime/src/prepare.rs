use std::collections::HashSet;
use std::ops::ControlFlow;

use runv8_execution::isolate::TaskPhase;

#[derive(Clone, Copy)]
pub enum PrepareOutcome {
    Prepared,
    Failed,
}

pub struct PrepareOperation<K> {
    pub key: K,
    pub worker_id: u16,
    pub phase_version: u64,
    pub operation_id: u64,
}

impl<K: PartialEq> PrepareOperation<K> {
    /// Only the owner of the current Preparing entry can resolve it.
    pub fn take_outcome(
        &self,
        key: &K,
        worker_id: u16,
        phase: TaskPhase,
        phase_version: u64,
        outcome: impl FnOnce() -> Option<PrepareOutcome>,
        pending: &mut HashSet<u64>,
    ) -> Option<PrepareOutcome> {
        if self.key != *key
            || self.worker_id != worker_id
            || phase != TaskPhase::Preparing
            || self.phase_version != phase_version
        {
            return None;
        }
        outcome().filter(|_| pending.remove(&self.operation_id))
    }
}

pub enum OperationRefusal {
    Full,
    IdExhausted,
}

pub fn reserve_operation(
    pending: &mut HashSet<u64>,
    last_id: &mut u64,
    capacity: usize,
) -> Result<u64, OperationRefusal> {
    if pending.len() >= capacity {
        return Err(OperationRefusal::Full);
    }
    let operation_id = last_id
        .checked_add(1)
        .ok_or(OperationRefusal::IdExhausted)?;
    *last_id = operation_id;
    pending.insert(operation_id);
    Ok(operation_id)
}

/// Pick the first worker with the least load in round-robin order.
pub fn least_loaded_worker(load: &[usize], next_worker: usize) -> usize {
    (0..load.len())
        .map(|step| (next_worker % load.len() + step) % load.len())
        .min_by_key(|&worker| load[worker])
        .unwrap_or(0)
}

/// Allocate outside the lifecycle hold, then let the driver check ownership
/// again and attempt entry together. Evaluation and resource drops follow entry.
pub fn initialize<Context, Pending, Entry, Error, Reply>(
    context: &mut Context,
    owns_task: impl FnOnce() -> bool,
    allocate: impl FnOnce(&mut Context) -> Result<Pending, Error>,
    enter: impl FnOnce(&mut Context, Pending) -> ControlFlow<Pending, Entry>,
    finish: impl FnOnce(&mut Context, ControlFlow<Pending, Entry>) -> Reply,
    ownership_lost: impl FnOnce() -> Error,
) -> Result<Reply, Error> {
    if !owns_task() {
        return Err(ownership_lost());
    }
    let pending = allocate(context)?;
    let attempt = enter(context, pending);
    Ok(finish(context, attempt))
}
