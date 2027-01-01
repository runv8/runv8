//! The times the Manager starts the Host with, as `--times` gives them. The Host runs by them
//! alone.

use std::sync::OnceLock;
use std::time::Duration;

/// The times of `--times`, in its order, which is that of `Times.HostArgument` in the Manager's
/// `internal/adapters/settings/timing`. The Manager works each out of its config file; the Host has no default of
/// any.
#[derive(Clone, Copy)]
pub(crate) struct Times {
    /// From a call's arrival, the time it has to start and to run.
    pub(crate) entry_deadline: Duration,
    /// How long the JavaScript of one call runs in total.
    pub(crate) run_time: Duration,
    /// From its start, the time a call has to be answered, its waits included.
    pub(crate) wait_time: Duration,
    /// How long the first run of a module takes at most.
    pub(crate) initialize_time: Duration,
    /// How long the answer to an HTTP request is waited for.
    pub(crate) http_answer_time: Duration,
    /// How long the header of an HTTP request can take.
    pub(crate) read_header_timeout: Duration,
    /// The wait for the response to one request of `fetch()`.
    pub(crate) fetch_response_time: Duration,
    /// The time of one `get()` of a binding, its wait for a permit included. The Manager gives
    /// no more than `wait_time`; where it is shorter, the module is told in time to do something
    /// else.
    pub(crate) fetch_get_time: Duration,
    /// How long a connection of `fetch()` waits for a next request. It holds room and a
    /// descriptor meanwhile, and the longer it waits the likelier its peer has closed it. How
    /// many may wait has no limit of its own: a Worker's are closed, the oldest first, as it
    /// needs their room, and closing one that the next request could have had uses up a port of
    /// the Pod for a while.
    pub(crate) fetch_idle_time: Duration,
    /// How far ahead an undated answer is placed when it is first selected. Also orders
    /// ready Prepare, End and Forget against Stats, measured from when the request was read.
    pub(crate) undated_priority_after: Duration,
    /// How far from the reading of a Stats request its answer is ordered.
    pub(crate) stats_priority_after: Duration,
}

static TIMES: OnceLock<Times> = OnceLock::new();

/// Once, before a worker starts.
pub(crate) fn set(times: Times) {
    let _ = TIMES.set(times);
}

pub(crate) fn get() -> Times {
    *TIMES.get().expect("set before the workers start")
}

impl Times {
    /// From eleven numbers of milliseconds separated by commas, each from 1 and of 32 bits.
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let times: Vec<Duration> = value.split(',').map(milliseconds).collect::<Option<_>>()?;
        match times.as_slice() {
            &[
                entry_deadline,
                run_time,
                wait_time,
                initialize_time,
                http_answer_time,
                read_header_timeout,
                fetch_response_time,
                fetch_get_time,
                fetch_idle_time,
                undated_priority_after,
                stats_priority_after,
            ] => Some(Self {
                entry_deadline,
                run_time,
                wait_time,
                initialize_time,
                http_answer_time,
                read_header_timeout,
                fetch_response_time,
                fetch_get_time,
                fetch_idle_time,
                undated_priority_after,
                stats_priority_after,
            }),
            _ => None,
        }
    }
}

/// Digits only, without a sign.
fn milliseconds(text: &str) -> Option<Duration> {
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let count = text.parse::<u32>().ok().filter(|&count| count > 0)?;
    Some(Duration::from_millis(count.into()))
}
