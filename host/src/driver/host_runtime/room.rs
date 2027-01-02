//! A room of bytes that the tasks of the Host share. A task that would then
//! hold more than is free is refused, so one that holds much is refused before
//! one that holds little.
//!
//! One room is for the answers not yet written: a worker hands an answer over
//! and goes on, and the connection's writer writes one at a time, so the answers
//! of many calls ending together would pile up outside every heap limit. Each
//! takes its room as it is made: one turn may make the answers of many calls.
//! Another is for what `fetch()` holds outside the heaps.
//!
//! The calls that are not finished are counted the same way, by their number and by their bytes
//! (`Seats`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError};

use runv8_execution::budget;
use runv8_host::{TaskKey, wire::MAX_JSON_BYTES};

static PAGE_BYTES: LazyLock<Option<usize>> = LazyLock::new(|| {
    usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|&size| size != 0)
});

pub(crate) enum OutputReserve {
    TooLarge,
    NoRoom,
    Allocation,
}

/// Reserves room before growing an answer buffer. Spare capacity is charged until freed.
pub(crate) fn reserve_output(
    output: &mut Vec<u8>,
    held: &Hold,
    length: usize,
) -> Result<(), OutputReserve> {
    if length > MAX_JSON_BYTES {
        return Err(OutputReserve::TooLarge);
    }
    if length <= output.capacity() {
        return Ok(());
    }
    let preferred = budget::preferred_output_capacity(length, *PAGE_BYTES, MAX_JSON_BYTES);
    let spare = output.capacity();
    let capacity = if preferred != length && held.fit(preferred - spare) {
        preferred
    } else if held.add(length - spare) {
        length
    } else {
        return Err(OutputReserve::NoRoom);
    };
    if output.try_reserve_exact(capacity - output.len()).is_err() {
        held.release(capacity - spare);
        return Err(OutputReserve::Allocation);
    }
    Ok(())
}

/// Gives back one thing that the task counted keeps only in case it is wanted again. False when
/// it keeps none.
type GiveBack = Box<dyn Fn(&Arc<AtomicUsize>) -> bool + Send + Sync>;

/// Counts the bytes held, and of them each task's, in a count the task keeps.
/// Both change only under `held`.
pub(crate) struct Room {
    size: usize,
    held: Mutex<usize>,
    refused: AtomicU64,
    spare: OnceLock<GiveBack>,
}

impl Room {
    pub(crate) fn new(size: usize) -> Arc<Self> {
        Arc::new(Self {
            size,
            held: Mutex::new(0),
            refused: AtomicU64::new(0),
            spare: OnceLock::new(),
        })
    }

    /// What a task keeps spare in this room is given back with `give` before the task is
    /// refused. It is called with no lock of the room held.
    pub(crate) fn give_back_with(
        &self,
        give: impl Fn(&Arc<AtomicUsize>) -> bool + Send + Sync + 'static,
    ) {
        // Once, before anything is held.
        let _ = self.spare.set(Box::new(give));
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

    /// The bytes held now.
    pub(crate) fn held(&self) -> usize {
        *self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many times there was no room.
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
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
    /// Gives back storage its holder has just freed.
    pub(crate) fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut held = self
            .room
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        *held -= bytes;
        self.task.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// Holds `bytes` more. False, and nothing more held, when the task would
    /// then hold more than is now free, with nothing spare left to give back.
    pub(crate) fn add(&self, bytes: usize) -> bool {
        while !self.fit(bytes) {
            if !self.room.spare.get().is_some_and(|give| give(&self.task)) {
                // Another may have given back what was spare since the last try.
                if self.fit(bytes) {
                    break;
                }
                self.room.refused.fetch_add(1, Ordering::Relaxed);
                return false;
            }
        }
        true
    }

    fn fit(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut held = self
            .room
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let own = self.task.load(Ordering::Relaxed);
        if !budget::fits(self.room.size, *held, own, bytes) {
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
        if !budget::fits(self.calls, taken.calls, calls, 1)
            || !budget::fits(self.bytes, taken.bytes, held, bytes)
        {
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
