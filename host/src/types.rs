use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub boot_id: String,
    pub owner_session: String,
    pub create_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskKey {
    pub task_id: String,
    pub generation: Generation,
}

impl TaskKey {
    pub fn is_valid(&self) -> bool {
        valid_identifier(&self.task_id)
            && valid_identifier(&self.generation.boot_id)
            && valid_identifier(&self.generation.owner_session)
            && self.generation.create_sequence != 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestroyCause {
    Term,
    Kill,
    Timeout,
    InitializeFailure,
}

/// What the destruction ended. `None`: the task never crossed Initialize's
/// entry gate, so only its stored source was released. `Idle`: an
/// initialized isolate with nothing running.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestroyExecutionKind {
    None,
    Idle,
    Initialize,
    Invoke,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestroyAck {
    pub key: TaskKey,
    pub worker_id: u16,
    pub cause: DestroyCause,
    pub execution_kind: DestroyExecutionKind,
    pub invoke_sequence: u64,
    /// The number of the task's last console record (0: it wrote none).
    pub log_seq: u64,
}

impl DestroyAck {
    pub fn is_valid(&self) -> bool {
        if !self.key.is_valid() {
            return false;
        }
        match (self.cause, self.execution_kind) {
            (DestroyCause::Term, DestroyExecutionKind::None | DestroyExecutionKind::Idle) => {
                self.invoke_sequence == 0
            }
            (
                DestroyCause::Kill,
                DestroyExecutionKind::None
                | DestroyExecutionKind::Idle
                | DestroyExecutionKind::Initialize,
            ) => self.invoke_sequence == 0,
            (DestroyCause::Kill | DestroyCause::Timeout, DestroyExecutionKind::Invoke) => {
                self.invoke_sequence > 0
            }
            (
                DestroyCause::Timeout | DestroyCause::InitializeFailure,
                DestroyExecutionKind::Initialize,
            ) => self.invoke_sequence == 0,
            _ => false,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("task already exists")]
    DuplicateTask,
    #[error("unknown task")]
    UnknownTask,
    #[error("task is already initialized")]
    TaskAlreadyInitialized,
    #[error("invalid heap size")]
    InvalidHeapSize,
    #[error("JavaScript exception")]
    JsException,
    #[error("invalid module")]
    InvalidModule,
    #[error("unsupported asynchronous module")]
    UnsupportedAsync,
    #[error("unsupported module import")]
    UnsupportedImport,
    #[error("invalid JSON")]
    InvalidJson,
    #[error("value is too large")]
    TooLarge,
    #[error("out of memory for a value")]
    OutOfMemory,
    #[error("execution deadline exceeded")]
    DeadlineExceeded,
    #[error("invoke expired before V8 entry")]
    QueueDeadlineExceeded,
    #[error("task execution was killed")]
    TaskKilled,
    #[error("fresh V8 statistics are unavailable")]
    StatsUnavailable,
    #[error("invoke sequence must be positive")]
    InvalidInvokeSequence,
    #[error("worker used from a different thread")]
    WrongThread,
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}
