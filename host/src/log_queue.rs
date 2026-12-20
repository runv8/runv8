//! The Host's console records on their way to the Manager. The workers put
//! each finished call's records here, and the invoke connection's writer takes
//! them, a bounded batch at a time, after the responses and acknowledgments it
//! has to send. Each task has a bounded queue of its own, filled without
//! waiting: a record that does not fit is not passed on, and its number,
//! missing from what reaches the Pod's log, is the report of its loss. One
//! task's records never take room from another's.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use crate::TaskKey;

/// The records one task's queue holds, and the bytes of their messages.
const TASK_RECORDS: usize = 256;
const TASK_BYTES: usize = 256 << 10;

pub(crate) struct LogRecord {
    pub(crate) key: TaskKey,
    pub(crate) level: &'static str,
    pub(crate) seq: u64,
    pub(crate) message: String,
}

#[derive(Default)]
struct TaskRecords {
    records: VecDeque<(&'static str, u64, String)>,
    bytes: usize,
}

#[derive(Default)]
struct Queues {
    tasks: HashMap<TaskKey, TaskRecords>,
    /// Tasks with records to take, in turn order.
    ready: VecDeque<TaskKey>,
}

type Wake = Box<dyn Fn() + Send + Sync>;

#[derive(Default)]
pub(crate) struct LogQueue {
    queues: Mutex<Queues>,
    /// Wakes the writer that takes the records.
    wake: Mutex<Option<Wake>>,
}

impl LogQueue {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Queues> {
        self.queues
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sets, or clears, the writer's wake.
    pub(crate) fn set_wake(&self, wake: Option<Wake>) {
        *self
            .wake
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = wake;
    }

    /// Whether no record waits.
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().tasks.is_empty()
    }

    /// Adds one call's records (stream, number, text) without waiting.
    pub(crate) fn push_call(&self, key: &TaskKey, records: Vec<(&'static str, u64, String)>) {
        if records.is_empty() {
            return;
        }
        let mut added = false;
        {
            let mut queues = self.lock();
            let Queues { tasks, ready } = &mut *queues;
            let task = tasks.entry(key.clone()).or_insert_with(|| {
                ready.push_back(key.clone());
                TaskRecords::default()
            });
            for (level, seq, message) in records {
                if task.records.len() >= TASK_RECORDS || task.bytes + message.len() > TASK_BYTES {
                    continue;
                }
                task.bytes += message.len();
                task.records.push_back((level, seq, message));
                added = true;
            }
            if task.records.is_empty() {
                tasks.remove(key);
                ready.retain(|ready| ready != key);
            }
        }
        if !added {
            return;
        }
        if let Some(wake) = self
            .wake
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            wake();
        }
    }

    /// Takes at most limit records, or about bytes of messages, one task's
    /// at a time in turn; a task's records come in their order.
    pub(crate) fn take(&self, limit: usize, bytes: usize) -> Vec<LogRecord> {
        let mut queues = self.lock();
        let mut records = Vec::new();
        let mut taken = 0;
        while records.len() < limit && taken < bytes {
            let Some(key) = queues.ready.pop_front() else {
                break;
            };
            let Some(task) = queues.tasks.get_mut(&key) else {
                continue;
            };
            if let Some((level, seq, message)) = task.records.pop_front() {
                task.bytes -= message.len();
                taken += message.len();
                records.push(LogRecord {
                    key: key.clone(),
                    level,
                    seq,
                    message,
                });
            }
            if task.records.is_empty() {
                queues.tasks.remove(&key);
            } else {
                queues.ready.push_back(key);
            }
        }
        records
    }
}
