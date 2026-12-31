//! The room for answers not yet written. A worker hands an answer over and
//! goes on, and the connection's writer writes one at a time, so the answers
//! of many calls ending together would pile up outside every heap limit. Each
//! takes its room as it is made: one turn may make the answers of many calls.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The most bytes of output the answers handed over and not yet dropped come
/// to: as much as 224 answers of 1 MiB.
const ANSWER_ROOM_BYTES: usize = 224 << 20;

/// Counts the output bytes of the answers in hand, and of them each task's, in
/// a count the task keeps. Both change only under `held`.
#[derive(Default)]
pub(super) struct AnswerRoom {
    held: Mutex<usize>,
}

impl AnswerRoom {
    /// Holds `bytes` for an answer of the task counted by `task` until the
    /// value is dropped. None when the task would then hold more than is now
    /// free: a task that holds much is refused before one that holds little.
    /// It never waits.
    pub(super) fn hold(
        self: &Arc<Self>,
        task: &Arc<AtomicUsize>,
        bytes: usize,
    ) -> Option<AnswerHold> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let own = task.load(Ordering::Relaxed);
        if own + bytes > ANSWER_ROOM_BYTES - *held {
            return None;
        }
        *held += bytes;
        task.store(own + bytes, Ordering::Relaxed);
        drop(held);
        Some(AnswerHold {
            room: Arc::clone(self),
            task: Arc::clone(task),
            bytes,
        })
    }
}

/// The room as one task takes it, during a turn of one of its calls.
pub(crate) struct TaskRoom {
    room: Arc<AnswerRoom>,
    task: Arc<AtomicUsize>,
}

impl TaskRoom {
    pub(super) fn new(room: &Arc<AnswerRoom>, task: Arc<AtomicUsize>) -> Self {
        Self {
            room: Arc::clone(room),
            task,
        }
    }

    /// `AnswerRoom::hold` for the task.
    pub(crate) fn hold(&self, bytes: usize) -> Option<AnswerHold> {
        self.room.hold(&self.task, bytes)
    }
}

/// The room one answer takes, given back where the answer is dropped.
pub(crate) struct AnswerHold {
    room: Arc<AnswerRoom>,
    task: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for AnswerHold {
    fn drop(&mut self) {
        let mut held = self
            .room
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *held -= self.bytes;
        self.task.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
