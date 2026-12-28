//! What the unit tests that run V8 share: the one thread this test binary uses
//! V8 on, and a task run on a `Worker` as the Host runs it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, mpsc};
use std::time::{Duration, Instant};

use crate::deadline::{DeadlineRegistry, ExecutionStartGate};
use crate::worker::{GatedInitializationEntry, GatedInvokeEntry, Worker, initialize_v8};
use crate::{EngineError, Generation, TaskKey};

/// A budget no test is meant to reach.
pub(crate) const FAR: Duration = Duration::from_secs(60);

type Job = Box<dyn FnOnce() + Send>;

/// Runs `job` on the one thread this test binary uses V8 on, the thread that initializes
/// it: with memory protection keys, a thread older than V8 may not run it.
pub(crate) fn on_v8_thread<T: Send + 'static>(job: impl FnOnce() -> T + Send + 'static) -> T {
    static JOBS: OnceLock<mpsc::Sender<Job>> = OnceLock::new();
    let jobs = JOBS.get_or_init(|| {
        let (sender, receiver) = mpsc::channel::<Job>();
        std::thread::spawn(move || {
            initialize_v8();
            for job in receiver {
                job();
            }
        });
        sender
    });
    let (sender, receiver) = mpsc::channel();
    jobs.send(Box::new(move || {
        let _ = sender.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
    }))
    .expect("the V8 thread takes jobs");
    match receiver.recv().expect("the V8 thread answers") {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// An initialized task on a `Worker` of its own, watchdog and all. It must be
/// made and used inside `on_v8_thread`.
pub(crate) struct Task {
    pub(crate) worker: Worker,
    pub(crate) key: TaskKey,
    calls: u64,
}

impl Task {
    pub(crate) fn initialize(source: String) -> Self {
        let (task, initialized) = Self::load(source, 256 << 20);
        initialized.expect("initialized");
        task
    }

    /// A task with a heap of `heap_bytes`, and how its Initialize ended.
    pub(crate) fn load(source: String, heap_bytes: u64) -> (Self, Result<(), EngineError>) {
        static TASKS: AtomicU64 = AtomicU64::new(0);
        DeadlineRegistry::initialize().expect("the deadline watchdog starts");
        let key = TaskKey {
            task_id: format!("test-{}", TASKS.fetch_add(1, Ordering::Relaxed)),
            generation: Generation {
                boot_id: "boot".to_owned(),
                owner_session: "session".to_owned(),
                create_sequence: 1,
            },
        };
        let mut worker = Worker::new(0);
        worker
            .prepare(key.clone(), source, heap_bytes, None)
            .expect("prepared");
        let far = Instant::now() + FAR;
        let slot = worker
            .allocate_prepared_initialization(&key, far)
            .expect("an isolate");
        let gate = ExecutionStartGate::new();
        let GatedInitializationEntry::Entered(entered) =
            worker.enter_prepared_initialization(&key, far, &gate, slot)
        else {
            panic!("initialization was not entered");
        };
        let initialized = worker.initialize_after_entry(&key, entered);
        let task = Self {
            worker,
            key,
            calls: 0,
        };
        (task, initialized)
    }

    /// One Invoke of the task's `handle` with the input `{}`, and `budget` for the call.
    pub(crate) fn call(&mut self, budget: Duration) -> Result<Vec<u8>, EngineError> {
        self.call_with(b"{}", budget)
    }

    /// One Invoke of the task's `handle` with `input`.
    pub(crate) fn call_with(
        &mut self,
        input: &[u8],
        budget: Duration,
    ) -> Result<Vec<u8>, EngineError> {
        self.calls += 1;
        let gate = ExecutionStartGate::new();
        let Ok(GatedInvokeEntry::Entered(prepared)) = self.worker.prepare_gated_invoke_entry(
            &self.key,
            Instant::now() + budget,
            self.calls,
            &gate,
        ) else {
            panic!("the call was not entered");
        };
        self.worker.invoke_after_entry(&self.key, input, prepared)
    }
}
