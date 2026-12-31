//! A room of bytes that the tasks of the Host share. A task that would then
//! hold more than is free is refused, so one that holds much is refused before
//! one that holds little.
//!
//! One room is for the answers not yet written: a worker hands an answer over
//! and goes on, and the connection's writer writes one at a time, so the answers
//! of many calls ending together would pile up outside every heap limit. Each
//! takes its room as it is made: one turn may make the answers of many calls.
//!
//! The calls that are not finished are counted the same way, by their number and by their bytes
//! (`Seats`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use runv8_host::TaskKey;

/// Counts the bytes held, and of them each task's, in a count the task keeps.
/// Both change only under `held`.
pub(crate) struct Room {
    size: usize,
    held: Mutex<usize>,
}

impl Room {
    pub(crate) fn new(size: usize) -> Arc<Self> {
        Arc::new(Self {
            size,
            held: Mutex::new(0),
        })
    }

    /// Holds `bytes` for the task counted by `task` until the value is dropped.
    /// None when there is no room for them. It never waits.
    pub(crate) fn hold(self: &Arc<Self>, task: &Arc<AtomicUsize>, bytes: usize) -> Option<Hold> {
        let hold = Hold {
            room: Arc::clone(self),
            task: Arc::clone(task),
            bytes: AtomicUsize::new(0),
        };
        hold.add(bytes).then_some(hold)
    }
}

/// The room as one task takes it, during a turn of one of its calls.
pub(crate) struct TaskRoom {
    room: Arc<Room>,
    task: Arc<AtomicUsize>,
}

impl TaskRoom {
    pub(super) fn new(room: &Arc<Room>, task: Arc<AtomicUsize>) -> Self {
        Self {
            room: Arc::clone(room),
            task,
        }
    }

    /// `Room::hold` for the task.
    pub(crate) fn hold(&self, bytes: usize) -> Option<Hold> {
        self.room.hold(&self.task, bytes)
    }
}

/// The room one thing takes, given back where it is dropped.
pub(crate) struct Hold {
    room: Arc<Room>,
    task: Arc<AtomicUsize>,
    bytes: AtomicUsize,
}

impl Hold {
    /// Holds `bytes` more. False, and nothing more held, when the task would
    /// then hold more than is now free.
    fn add(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut held = self
            .room
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let own = self.task.load(Ordering::Relaxed);
        if own + bytes > self.room.size - *held {
            return false;
        }
        *held += bytes;
        self.task.store(own + bytes, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        true
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut held = self
            .room
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let bytes = *self.bytes.get_mut();
        *held -= bytes;
        self.task.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// The calls a Host holds, by both ways they come: the Manager's connection and the connections
/// it accepted itself. Nothing is locked while its lock is held.
pub(crate) struct Seats {
    calls: usize,
    bytes: usize,
    taken: Mutex<Taken>,
}

#[derive(Default)]
struct Taken {
    calls: usize,
    bytes: usize,
    tasks: HashMap<TaskKey, (usize, usize)>,
}

impl Seats {
    pub(crate) fn new(calls: usize, bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            calls,
            bytes,
            taken: Mutex::default(),
        })
    }

    /// A seat for a call of the task with `bytes`. None when what the task would then hold, of
    /// calls or of bytes, is more than is free. It never waits for one.
    pub(crate) fn take(self: &Arc<Self>, key: &TaskKey, bytes: usize) -> Option<Seat> {
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let (calls, held) = taken.tasks.get(key).copied().unwrap_or_default();
        if calls + 1 > self.calls - taken.calls || held + bytes > self.bytes - taken.bytes {
            return None;
        }
        taken.calls += 1;
        taken.bytes += bytes;
        taken.tasks.insert(key.clone(), (calls + 1, held + bytes));
        Some(Seat {
            seats: Arc::clone(self),
            key: key.clone(),
            calls: 1,
            bytes,
        })
    }
}

/// What one thing takes among the seats, given back where it is dropped.
pub(crate) struct Seat {
    seats: Arc<Seats>,
    key: TaskKey,
    calls: usize,
    bytes: usize,
}

impl Seat {
    /// Parts with `bytes` of what it holds, which are then the other's to give back.
    pub(crate) fn split(&mut self, bytes: usize) -> Self {
        self.bytes -= bytes;
        Self {
            seats: Arc::clone(&self.seats),
            key: self.key.clone(),
            calls: 0,
            bytes,
        }
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut taken = self
            .seats
            .taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        taken.calls -= self.calls;
        taken.bytes -= self.bytes;
        if let Some((calls, held)) = taken.tasks.get_mut(&self.key) {
            *calls -= self.calls;
            *held -= self.bytes;
            if *calls == 0 && *held == 0 {
                taken.tasks.remove(&self.key);
            }
        }
    }
}
