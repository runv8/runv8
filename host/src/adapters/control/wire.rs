use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::de::{DeserializeOwned, Deserializer, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use thiserror::Error;

use crate::{DestroyAck, TaskKey};

pub const PROTOCOL_VERSION: u16 = 1;
pub const MAX_FRAME_SIZE: usize = 4 * 1024 * 1024;
pub const MAX_CODE_BYTES: usize = 1 << 20;
pub const MAX_JSON_BYTES: usize = 1 << 20;
pub const MAX_LOG_MESSAGE_BYTES: usize = 16 << 10;
pub(crate) const MAX_IDENTIFIER_BYTES: usize = 128;
/// The requests the Manager keeps pending on a connection at most (`MaxPendingRequests`).
const MAX_PENDING_REQUESTS: usize = 4096;
/// The requests of a connection that may be unanswered at once: those, and the Manager's Check,
/// which takes none of their seats and of which there is one at most.
pub const MAX_IN_FLIGHT_REQUEST_IDS: usize = MAX_PENDING_REQUESTS + 1;
const COMPLETED_REQUEST_ID_WINDOW: usize = 1024;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("protocol I/O failed")]
    Io(#[from] io::Error),
    #[error("protocol frame is empty")]
    EmptyFrame,
    #[error("protocol frame exceeds 4 MiB")]
    FrameTooLarge,
    #[error("protocol frame allocation failed")]
    AllocationFailed,
    #[error("protocol body is not valid UTF-8")]
    InvalidUtf8,
    #[error("protocol body is not valid JSON")]
    InvalidJson,
    #[error("unsupported protocol version")]
    UnsupportedVersion,
    #[error("unknown protocol method")]
    UnknownMethod,
    #[error("invalid protocol request")]
    InvalidRequest,
    #[error("invalid protocol payload")]
    InvalidPayload,
    #[error("invalid protocol response")]
    InvalidResponse,
    #[error("invalid protocol event")]
    InvalidEvent,
}

impl WireError {
    pub(crate) fn diagnostic_class(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::EmptyFrame => "empty_frame",
            Self::FrameTooLarge => "frame_too_large",
            Self::AllocationFailed => "allocation_failed",
            Self::InvalidUtf8 => "invalid_utf8",
            Self::InvalidJson => "invalid_json",
            Self::UnsupportedVersion => "unsupported_version",
            Self::UnknownMethod => "unknown_method",
            Self::InvalidRequest => "invalid_request",
            Self::InvalidPayload => "invalid_payload",
            Self::InvalidResponse => "invalid_response",
            Self::InvalidEvent => "invalid_event",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Prepare,
    Initialize,
    Invoke,
    End,
    Forget,
    Stats,
    /// Asks the net thread, and names no task.
    Check,
}

impl Method {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "Prepare" => Some(Self::Prepare),
            "Initialize" => Some(Self::Initialize),
            "Invoke" => Some(Self::Invoke),
            "End" => Some(Self::End),
            "Forget" => Some(Self::Forget),
            "Stats" => Some(Self::Stats),
            "Check" => Some(Self::Check),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepare => "Prepare",
            Self::Initialize => "Initialize",
            Self::Invoke => "Invoke",
            Self::End => "End",
            Self::Forget => "Forget",
            Self::Stats => "Stats",
            Self::Check => "Check",
        }
    }
}

pub struct Request {
    pub request_id: String,
    pub method: Method,
    pub key: TaskKey,
    pub payload: RequestPayload,
}

/// A request read from either Host connection.
// One lives at a time, on its way from the reader to its use.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ControlRequest {
    Task(Request),
    /// The frame that carries the Manager's end of the road.
    RoadChannel,
}

const ROAD_CHANNEL_FRAME: &[u8] = br#"{"version":1,"event":"road_channel"}"#;

pub enum RequestPayload {
    Prepare(PreparePayload),
    Initialize(InitializePayload),
    Invoke(InvokePayload),
    End(EndPayload),
    /// A Forget that names the receipt it releases.
    ForgetReceipt(DestroyAck),
    Check(CheckPayload),
    Empty,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRequest {
    version: u16,
    request_id: String,
    method: String,
    task_id: String,
    generation: crate::Generation,
    payload: Box<RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparePayload {
    pub code_utf8: String,
    pub module_digest: String,
    pub heap_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_environment")]
    pub env: Option<HashMap<String, String>>,
    /// The names under which `env` has a binding object, in byte order.
    #[serde(default)]
    pub bindings: Vec<String>,
}

fn deserialize_environment<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct EnvironmentVisitor;

    impl<'de> Visitor<'de> for EnvironmentVisitor {
        type Value = HashMap<String, String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an environment object with unique string keys and values")
        }

        fn visit_map<M>(self, mut entries: M) -> Result<Self::Value, M::Error>
        where
            M: MapAccess<'de>,
        {
            let mut env = HashMap::new();
            while let Some((name, value)) = entries.next_entry()? {
                if env.insert(name, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate environment key"));
                }
            }
            Ok(env)
        }
    }

    deserializer.deserialize_map(EnvironmentVisitor).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitializePayload {
    pub deadline_unix_ms: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvokePayload {
    pub invoke_sequence: u64,
    pub input_json: String,
    pub deadline_unix_ms: i64,
}

/// How far an End asked a task to end, as the Host keeps it: a kill raises a
/// drain asked before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationMode {
    Drain,
    Kill,
}

/// How an End asks a task to end: `term` lets a running call finish, `kill`
/// stops it. A kill raises a term asked before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum EndMode {
    #[serde(rename = "term")]
    Term,
    #[serde(rename = "kill")]
    Kill,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndPayload {
    pub mode: EndMode,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForgetPayload {
    receipt: DestroyAck,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckPayload {
    /// How long past its entry deadline a call the Host accepted itself may be owed its
    /// worker's reply.
    pub answer_grace_ms: u64,
}

/// A Check's answer.
#[derive(Serialize)]
pub struct CheckResult {
    /// A call the Host accepted itself is overdue.
    pub overdue: bool,
}

#[derive(Serialize)]
pub struct PrepareResult {
    pub prepared: bool,
}

#[derive(Serialize)]
pub struct InitializeResult {
    pub worker_id: u16,
    /// The module may use `fetch()`: before its first Invoke, the Host needs the road to the
    /// Manager.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub fetch: bool,
}

#[derive(Serialize)]
pub struct InvokeResult {
    pub output_json: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EndState {
    /// The task's receipt does not exist yet; one will.
    Accepted,
    /// The task has ended: `receipt` is its receipt.
    Ended,
}

/// End's answer: `ended` with the task's receipt, or `accepted`.
#[derive(Serialize)]
pub struct EndResult {
    pub state: EndState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt: Option<DestroyAck>,
}

/// A Forget's answer: it released the task its receipt names.
#[derive(Clone, Serialize)]
pub struct ForgetResult {
    pub forgotten: bool,
}

#[derive(Serialize)]
pub struct StatsResult {
    pub heap_used_bytes: u64,
    pub heap_limit_bytes: u64,
    pub external_bytes: u64,
    pub cpu_ns: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyPayload {}

impl Request {
    fn decode(body: &[u8], binding_name_bytes: usize) -> Result<Self, WireError> {
        if std::str::from_utf8(body).is_err() {
            return Err(WireError::InvalidUtf8);
        }
        let raw: RawRequest = serde_json::from_slice(body).map_err(|_| WireError::InvalidJson)?;
        if raw.version != PROTOCOL_VERSION {
            return Err(WireError::UnsupportedVersion);
        }
        if !valid_identifier(&raw.request_id) {
            return Err(WireError::InvalidRequest);
        }
        let method = Method::parse(&raw.method).ok_or(WireError::UnknownMethod)?;
        let key = TaskKey {
            task_id: raw.task_id,
            generation: raw.generation,
        };
        if method != Method::Check {
            validate_key(&key)?;
        } else if !is_no_task(&key) {
            return Err(WireError::InvalidRequest);
        }
        let payload = match method {
            Method::Prepare => {
                let payload: PreparePayload = decode_payload(&raw.payload)?;
                if payload.code_utf8.len() > MAX_CODE_BYTES
                    || payload.heap_bytes == 0
                    || !valid_sha256(&payload.module_digest)
                    || payload.env.as_ref().is_some_and(|env| {
                        env.iter().any(|(name, value)| {
                            name.is_empty() || name.contains(['=', '\0']) || value.contains('\0')
                        })
                    })
                    || !valid_bindings(&payload.bindings, payload.env.as_ref(), binding_name_bytes)
                {
                    return Err(WireError::InvalidPayload);
                }
                RequestPayload::Prepare(payload)
            }
            Method::Initialize => RequestPayload::Initialize(decode_payload(&raw.payload)?),
            Method::Invoke => {
                let payload: InvokePayload = decode_payload(&raw.payload)?;
                if payload.invoke_sequence == 0
                    || payload.input_json.len() > MAX_JSON_BYTES
                    || serde_json::from_str::<serde::de::IgnoredAny>(&payload.input_json).is_err()
                {
                    return Err(WireError::InvalidPayload);
                }
                RequestPayload::Invoke(payload)
            }
            Method::End => RequestPayload::End(decode_payload(&raw.payload)?),
            Method::Forget => {
                let payload: ForgetPayload = decode_payload(&raw.payload)?;
                if !payload.receipt.is_valid() || payload.receipt.key != key {
                    return Err(WireError::InvalidPayload);
                }
                RequestPayload::ForgetReceipt(payload.receipt)
            }
            Method::Stats => {
                let _: EmptyPayload = decode_payload(&raw.payload)?;
                RequestPayload::Empty
            }
            Method::Check => RequestPayload::Check(decode_payload(&raw.payload)?),
        };
        Ok(Self {
            request_id: raw.request_id,
            method,
            key,
            payload,
        })
    }

    pub fn response_deadline(&self) -> Option<Instant> {
        let deadline_unix_ms = match &self.payload {
            RequestPayload::Initialize(payload) => Some(payload.deadline_unix_ms),
            RequestPayload::Invoke(payload) => Some(payload.deadline_unix_ms),
            _ => None,
        }?;

        let wall_now = SystemTime::now();
        let monotonic_now = Instant::now();
        let remaining = if deadline_unix_ms <= 0 {
            Duration::ZERO
        } else {
            let wall_deadline =
                UNIX_EPOCH.checked_add(Duration::from_millis(deadline_unix_ms as u64))?;
            wall_deadline
                .duration_since(wall_now)
                .unwrap_or(Duration::ZERO)
        };
        monotonic_now.checked_add(remaining)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RequestIdError {
    Duplicate,
    TooManyInFlight,
}

#[derive(Default)]
pub struct RequestIdTracker {
    in_flight: HashSet<String>,
    completed: VecDeque<String>,
    completed_set: HashSet<String>,
}

impl RequestIdTracker {
    pub fn begin(&mut self, request_id: &str) -> Result<(), RequestIdError> {
        if self.in_flight.contains(request_id) || self.completed_set.contains(request_id) {
            return Err(RequestIdError::Duplicate);
        }
        if self.in_flight.len() >= MAX_IN_FLIGHT_REQUEST_IDS {
            return Err(RequestIdError::TooManyInFlight);
        }
        self.in_flight.insert(request_id.to_owned());
        Ok(())
    }

    pub fn complete(&mut self, request_id: &str) {
        if !self.in_flight.remove(request_id) {
            return;
        }
        self.completed.push_back(request_id.to_owned());
        self.completed_set.insert(request_id.to_owned());
        if self.completed.len() > COMPLETED_REQUEST_ID_WINDOW {
            if let Some(evicted) = self.completed.pop_front() {
                self.completed_set.remove(&evicted);
            }
        }
    }
}

fn decode_payload<T: DeserializeOwned>(raw: &RawValue) -> Result<T, WireError> {
    serde_json::from_str(raw.get()).map_err(|_| WireError::InvalidPayload)
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Names of bindings, each after the one before it and none also an environment variable's.
fn valid_bindings(
    names: &[String],
    env: Option<&HashMap<String, String>>,
    name_bytes: usize,
) -> bool {
    names.windows(2).all(|pair| pair[0] < pair[1])
        && names.iter().all(|name| {
            (1..=name_bytes).contains(&name.len())
                && !name.starts_with(|first: char| first.is_ascii_digit())
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                && !env.is_some_and(|env| env.contains_key(name))
        })
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The empty task, which a request that names none carries.
fn is_no_task(key: &TaskKey) -> bool {
    key.task_id.is_empty()
        && key.generation.boot_id.is_empty()
        && key.generation.owner_session.is_empty()
        && key.generation.create_sequence == 0
}

fn validate_key(key: &TaskKey) -> Result<(), WireError> {
    if !valid_identifier(&key.task_id)
        || !valid_identifier(&key.generation.boot_id)
        || !valid_identifier(&key.generation.owner_session)
        || key.generation.create_sequence == 0
    {
        return Err(WireError::InvalidRequest);
    }
    Ok(())
}

pub(crate) fn read_connection_frame<R: Read>(
    reader: &mut R,
    binding_name_bytes: usize,
) -> Result<Option<(ControlRequest, usize)>, WireError> {
    let Some(body) = read_frame_body(reader)? else {
        return Ok(None);
    };
    let request = if body == ROAD_CHANNEL_FRAME {
        ControlRequest::RoadChannel
    } else {
        ControlRequest::Task(Request::decode(&body, binding_name_bytes)?)
    };
    Ok(Some((request, 4 + body.len())))
}

// EOF between frames is clean. Once any prefix byte has arrived, read_exact
// reports EOF in the remaining prefix or body as a truncated frame.
fn read_frame_body<R: Read>(reader: &mut R) -> Result<Option<Vec<u8>>, WireError> {
    let mut prefix = [0_u8; 4];
    let read = loop {
        match reader.read(&mut prefix) {
            Ok(0) => return Ok(None),
            Ok(read) => break read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    };
    reader.read_exact(&mut prefix[read..])?;
    let length = u32::from_be_bytes(prefix) as usize;
    if length == 0 {
        return Err(WireError::EmptyFrame);
    }
    if length > MAX_FRAME_SIZE {
        return Err(WireError::FrameTooLarge);
    }
    let mut body = Vec::new();
    body.try_reserve_exact(length)
        .map_err(|_| WireError::AllocationFailed)?;
    body.resize(length, 0);
    reader.read_exact(&mut body)?;
    Ok(Some(body))
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteError {
    pub code: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
    /// The receipt of the task this failed Initialize or Invoke ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt: Option<DestroyAck>,
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub version: u16,
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<RemoteError>,
}

impl Response {
    pub(crate) fn is_ok(&self) -> bool {
        self.error.is_none()
    }

    pub fn success<T: Serialize>(request_id: &str, result: &T) -> Result<Self, WireError> {
        if !valid_identifier(request_id) {
            return Err(WireError::InvalidResponse);
        }
        let raw = serde_json::to_string(result).map_err(|_| WireError::InvalidResponse)?;
        if !raw.trim_start().starts_with('{') {
            return Err(WireError::InvalidResponse);
        }
        let result = RawValue::from_string(raw).map_err(|_| WireError::InvalidResponse)?;
        Ok(Self {
            version: PROTOCOL_VERSION,
            request_id: request_id.to_owned(),
            result: Some(result),
            error: None,
        })
    }

    pub fn failure(request_id: &str, code: &str, message: &str) -> Result<Self, WireError> {
        Self::failure_with_receipt(request_id, code, message, None)
    }

    /// A failure that ended the task: it carries the task's receipt.
    pub fn failure_with_receipt(
        request_id: &str,
        code: &str,
        message: &str,
        receipt: Option<DestroyAck>,
    ) -> Result<Self, WireError> {
        if !valid_identifier(request_id)
            || !valid_identifier(code)
            || message.len() > 1024
            || receipt.as_ref().is_some_and(|receipt| !receipt.is_valid())
        {
            return Err(WireError::InvalidResponse);
        }
        Ok(Self {
            version: PROTOCOL_VERSION,
            request_id: request_id.to_owned(),
            result: None,
            error: Some(RemoteError {
                code: code.to_owned(),
                message: message.to_owned(),
                receipt,
            }),
        })
    }
}

pub fn write_response<W: Write>(writer: &mut W, response: &Response) -> Result<(), WireError> {
    let body = serde_json::to_vec(response).map_err(|_| WireError::InvalidResponse)?;
    write_json_frame(writer, &body)
}

/// The raw pieces of a byte response, validated before the writer queues it.
pub(crate) struct InvokeBytes {
    metadata: String,
    body: Vec<u8>,
    length: u32,
}

impl InvokeBytes {
    pub(crate) fn new(
        request_id: &str,
        metadata: String,
        body: Vec<u8>,
    ) -> Result<Self, WireError> {
        if !valid_identifier(request_id) {
            return Err(WireError::InvalidResponse);
        }
        if metadata
            .len()
            .checked_add(body.len())
            .is_none_or(|length| length > MAX_JSON_BYTES)
        {
            return Err(WireError::FrameTooLarge);
        }
        // Standard Base64 (RFC 4648) pads the last group to four digits.
        let encoded_length = body
            .len()
            .div_ceil(3)
            .checked_mul(4)
            .ok_or(WireError::FrameTooLarge)?;
        let mut length = FrameLength(Some(encoded_length));
        write_invoke_bytes_json(&mut length, request_id, &metadata, |_| Ok(()))?;
        let length = length
            .0
            .filter(|length| *length <= MAX_FRAME_SIZE)
            .and_then(|length| u32::try_from(length).ok())
            .ok_or(WireError::FrameTooLarge)?;
        Ok(Self {
            metadata,
            body,
            length,
        })
    }

    /// Encodes directly into the sending frame. `request_id` is the same ID used to size it.
    pub(crate) fn encode(&self, request_id: &str) -> Result<Vec<u8>, WireError> {
        let prefix = self.length.to_be_bytes();
        let length = prefix
            .len()
            .checked_add(self.length as usize)
            .ok_or(WireError::FrameTooLarge)?;
        let mut frame = Vec::new();
        frame
            .try_reserve_exact(length)
            .map_err(|_| WireError::AllocationFailed)?;
        frame.extend_from_slice(&prefix);
        write_invoke_bytes_json(&mut frame, request_id, &self.metadata, |frame| {
            for group in crate::adapters::control::body::base64_groups(&self.body) {
                frame.extend_from_slice(&group);
            }
            Ok(())
        })?;
        debug_assert_eq!(length, frame.len());
        Ok(frame)
    }
}

// Count the same JSON quoting and envelope that will be written at send time.
struct FrameLength(Option<usize>);

impl Write for FrameLength {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.and_then(|length| length.checked_add(buf.len()));
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_invoke_bytes_json<W: Write>(
    writer: &mut W,
    request_id: &str,
    metadata: &str,
    write_body: impl FnOnce(&mut W) -> io::Result<()>,
) -> Result<(), WireError> {
    // The validated ID needs no quoting beyond the string delimiters. The body goes
    // first so the Manager recognizes the response in its general decoder.
    write!(
        writer,
        "{{\"version\":{PROTOCOL_VERSION},\"request_id\":\"{request_id}\",\"result\":{{\"body_base64\":\""
    )?;
    write_body(writer)?;
    writer.write_all(b"\",\"output_json\":")?;
    serde_json::to_writer(&mut *writer, metadata).map_err(|_| WireError::InvalidResponse)?;
    writer.write_all(b"}}")?;
    Ok(())
}

fn write_json_frame<W: Write>(writer: &mut W, body: &[u8]) -> Result<(), WireError> {
    if body.is_empty() {
        return Err(WireError::EmptyFrame);
    }
    if body.len() > MAX_FRAME_SIZE {
        return Err(WireError::FrameTooLarge);
    }
    std::str::from_utf8(body).map_err(|_| WireError::InvalidUtf8)?;
    let length = u32::try_from(body.len()).map_err(|_| WireError::FrameTooLarge)?;
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(body)?;
    Ok(())
}

/// One console record of a task. seq numbers the task's records, stdout and
/// stderr in one sequence from 1, counting the records the Host did not keep;
/// the task's DestroyAck carries the number of its last one (log_seq), so a
/// missing number is a record lost on the way. A shared Host is trusted to
/// attribute the records among its own tasks: the key is the Host's word.
#[derive(Serialize)]
#[serde(deny_unknown_fields)]
pub struct LogEventPayload {
    pub key: TaskKey,
    pub level: String,
    pub seq: u64,
    pub message: String,
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
struct EventEnvelope<T: Serialize> {
    version: u16,
    event: &'static str,
    payload: T,
}

pub fn write_destroy_ack<W: Write>(writer: &mut W, ack: &DestroyAck) -> Result<(), WireError> {
    if !ack.is_valid() {
        return Err(WireError::InvalidEvent);
    }
    let event = EventEnvelope {
        version: PROTOCOL_VERSION,
        event: "DestroyAck",
        payload: ack,
    };
    let body = serde_json::to_vec(&event).map_err(|_| WireError::InvalidEvent)?;
    write_json_frame(writer, &body)
}

pub fn write_log<W: Write>(writer: &mut W, payload: &LogEventPayload) -> Result<(), WireError> {
    let body = encode_log_event(payload)?;
    write_json_frame(writer, &body)
}

fn encode_log_event(payload: &LogEventPayload) -> Result<Vec<u8>, WireError> {
    if !valid_identifier(&payload.key.task_id)
        || !valid_identifier(&payload.key.generation.boot_id)
        || !valid_identifier(&payload.key.generation.owner_session)
        || payload.key.generation.create_sequence == 0
        || (payload.level != "stdout" && payload.level != "stderr")
        || payload.seq == 0
        || payload.message.len() > MAX_LOG_MESSAGE_BYTES
    {
        return Err(WireError::InvalidEvent);
    }
    let event = EventEnvelope {
        version: PROTOCOL_VERSION,
        event: "Log",
        payload,
    };
    serde_json::to_vec(&event).map_err(|_| WireError::InvalidEvent)
}
