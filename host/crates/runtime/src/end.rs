use runv8_execution::isolate::TaskPhase;

pub fn kill_requested(already_kill: bool, requests_kill: bool) -> bool {
    already_kill || requests_kill
}

/// End can reserve destruction when initialization was held off, or when
/// there is no running work and no accepted call can still enter.
pub fn reserve_on_request(
    phase: TaskPhase,
    idle: bool,
    initialize_held_off: bool,
    invoke_running: bool,
    waits_to_resume: bool,
    kill: bool,
    has_unentered: impl FnOnce() -> bool,
) -> bool {
    let invokes_ended =
        phase.can_reserve_after_invoke(true, invoke_running, !kill && waits_to_resume)
            && !has_unentered();
    idle || initialize_held_off || invokes_ended
}

/// Observe receipts before the queue, and ask about queued work only for a
/// task whose destruction may now be reserved.
pub fn reserve_after_invoke(
    phase: TaskPhase,
    ending: bool,
    invoke_running: bool,
    waiting: bool,
    has_receipt: impl FnOnce() -> bool,
    has_unentered: impl FnOnce() -> bool,
) -> bool {
    phase.can_reserve_after_invoke(ending, invoke_running, waiting)
        && !has_receipt()
        && !has_unentered()
}

pub enum ForgetRefusal {
    Mismatch,
    Busy,
}

/// Match the published receipt before asking the scheduler to release its entry.
pub fn forget<Receipt: PartialEq>(
    published: Option<&Receipt>,
    named: &Receipt,
    terminated: bool,
    release_if_idle: impl FnOnce() -> bool,
) -> Result<(), ForgetRefusal> {
    if published != Some(named) {
        return Err(ForgetRefusal::Mismatch);
    }
    if !terminated || !release_if_idle() {
        return Err(ForgetRefusal::Busy);
    }
    Ok(())
}

/// Publish the worker's receipts in the order it recorded them, keeping a
/// copy of the receipt for the task whose turn is completing.
pub fn publish_receipts<K: PartialEq, Receipt: Clone>(
    key: &K,
    receipts: impl IntoIterator<Item = Receipt>,
    key_of: impl Fn(&Receipt) -> &K,
    mut publish: impl FnMut(Receipt),
) -> Option<Receipt> {
    let mut own = None;
    for receipt in receipts {
        if key_of(&receipt) == key {
            own = Some(receipt.clone());
        }
        publish(receipt);
    }
    own
}
