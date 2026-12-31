//! A worker's queue of commands.

use std::collections::VecDeque;
use std::sync::mpsc::{RecvError, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use super::WorkerCommand;

/// An unbounded channel with one sender and one receiver that keeps one place for Invoke. The
/// worker's scheduler reserves one Invoke at a time, so an Invoke still here when the next is sent
/// names a reservation that is gone, and is replaced. Its turn stays where it was, and is received
/// as a ReplacedInvoke.
///
/// It holds at most 3 × 512 + 3 commands. A task has at most one Prepare, one Initialize and one
/// destruction's Wake here. One left by a task that is gone is ahead of the Prepare of the task in
/// its place, which is neither initialized nor destroyed before the worker takes that Prepare. So
/// there are at most 512 of each, the Wake for the end of the invoke connection, the Invoke, and
/// the Wake of a nudge, which is queued only when nothing else is.
pub(super) fn channel() -> (CommandSender, CommandReceiver) {
    let shared = Arc::new(Shared::default());
    (CommandSender(Arc::clone(&shared)), CommandReceiver(shared))
}

pub(super) struct CommandSender(Arc<Shared>);

pub(super) struct CommandReceiver(Arc<Shared>);

/// The receiver is gone.
pub(super) struct Closed;

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    /// Every command but Invoke, in the order sent, each with its place among all sent.
    queued: VecDeque<(u64, WorkerCommand)>,
    invoke: Option<(u64, WorkerCommand)>,
    /// The place of the last command sent, and of the last received.
    sent: u64,
    taken: u64,
    receiver_waits: bool,
    sender_gone: bool,
    receiver_gone: bool,
}

impl CommandSender {
    pub(super) fn send(&self, command: WorkerCommand) -> Result<(), Closed> {
        let mut state = self.0.state();
        if state.receiver_gone {
            return Err(Closed);
        }
        state.sent += 1;
        let place = state.sent;
        if matches!(command, WorkerCommand::Invoke { .. }) {
            state.invoke = Some((place, command));
        } else {
            state.queued.push_back((place, command));
        }
        let wake = std::mem::take(&mut state.receiver_waits);
        drop(state);
        if wake {
            self.0.changed.notify_one();
        }
        Ok(())
    }

    /// Has the worker look around again before it waits, for something that is not a command.
    /// Queued commands do that already: the worker takes them before it waits.
    pub(super) fn nudge(&self) {
        let mut state = self.0.state();
        if state.receiver_gone || state.taken != state.sent {
            return;
        }
        state.sent += 1;
        let place = state.sent;
        state.queued.push_back((place, WorkerCommand::Wake));
        let wake = std::mem::take(&mut state.receiver_waits);
        drop(state);
        if wake {
            self.0.changed.notify_one();
        }
    }
}

impl Drop for CommandSender {
    fn drop(&mut self) {
        self.0.state().sender_gone = true;
        self.0.changed.notify_one();
    }
}

impl CommandReceiver {
    pub(super) fn recv(&self) -> Result<WorkerCommand, RecvError> {
        self.0
            .changed
            .wait_while(self.0.state(), State::must_wait)
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or(RecvError)
    }

    pub(super) fn try_recv(&self) -> Result<WorkerCommand, TryRecvError> {
        let mut state = self.0.state();
        match state.take() {
            Some(command) => Ok(command),
            None if state.sender_gone => Err(TryRecvError::Disconnected),
            None => Err(TryRecvError::Empty),
        }
    }

    pub(super) fn recv_timeout(&self, timeout: Duration) -> Result<WorkerCommand, RecvTimeoutError> {
        let (mut state, _) = self
            .0
            .changed
            .wait_timeout_while(self.0.state(), timeout, State::must_wait)
            .unwrap_or_else(PoisonError::into_inner);
        match state.take() {
            Some(command) => Ok(command),
            None if state.sender_gone => Err(RecvTimeoutError::Disconnected),
            None => Err(RecvTimeoutError::Timeout),
        }
    }
}

impl Drop for CommandReceiver {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.receiver_gone = true;
        // Dropped after the lock: a command holds its reply's sender.
        let left = (std::mem::take(&mut state.queued), state.invoke.take());
        drop(state);
        drop(left);
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn must_wait(&mut self) -> bool {
        self.receiver_waits = self.taken == self.sent && !self.sender_gone;
        self.receiver_waits
    }

    /// The command of the next place. A place that holds none was a replaced Invoke's.
    fn take(&mut self) -> Option<WorkerCommand> {
        if self.taken == self.sent {
            return None;
        }
        self.taken += 1;
        let place = self.taken;
        let held = if self.queued.front().is_some_and(|held| held.0 == place) {
            self.queued.pop_front()
        } else {
            self.invoke.take_if(|held| held.0 == place)
        };
        Some(held.map_or(WorkerCommand::ReplacedInvoke, |(_, command)| command))
    }
}
