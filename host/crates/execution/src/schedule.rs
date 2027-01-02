use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::time::{Duration, Instant};

/// Observes queue changes at the point they happen.
pub trait QueueCounters: Clone {
    fn enqueue(&self);
    fn dequeue(&self, count: usize);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduledInvoke {
    queue_id: u64,
    schedule_id: u64,
}

#[derive(Debug)]
pub struct PendingInvoke<T> {
    pub value: T,
    pub caller_deadline: Instant,
}

struct ScheduledPayload<T> {
    ticket: ScheduledInvoke,
    pending: PendingInvoke<T>,
}

#[derive(Debug)]
pub enum BeginOutcome<T> {
    Started(PendingInvoke<T>),
    Expired(T),
    NotEntered(PendingInvoke<T>),
    Cancelled,
}

#[derive(Debug)]
pub struct QueuePromotion<T> {
    pub expired: Vec<T>,
    pub ticket_exhausted: Vec<T>,
    pub scheduled: Option<ScheduledInvoke>,
}

#[derive(Debug)]
pub enum QueueAdmission<T> {
    Start(ScheduledInvoke),
    Queued,
    Expired(T),
    Full(T),
    TicketExhausted(T),
}

struct PerTaskInvokeQueue<T, C: QueueCounters> {
    queue_id: u64,
    next_schedule_id: u64,
    scheduled: Option<ScheduledPayload<T>>,
    active: bool,
    waiting: VecDeque<PendingInvoke<T>>,
    waiting_capacity: usize,
    counters: Option<C>,
}

impl<T, C: QueueCounters> PerTaskInvokeQueue<T, C> {
    fn new(queue_id: u64, waiting_capacity: usize, counters: &Option<C>) -> Self {
        Self {
            queue_id,
            next_schedule_id: 1,
            scheduled: None,
            active: false,
            waiting: VecDeque::with_capacity(waiting_capacity),
            waiting_capacity,
            counters: counters.clone(),
        }
    }

    fn ticket(&mut self) -> Option<ScheduledInvoke> {
        let next = self.next_schedule_id.checked_add(1)?;
        let ticket = ScheduledInvoke {
            queue_id: self.queue_id,
            schedule_id: self.next_schedule_id,
        };
        self.next_schedule_id = next;
        Some(ticket)
    }

    fn schedule(&mut self, pending: PendingInvoke<T>) -> Result<ScheduledInvoke, T> {
        let Some(ticket) = self.ticket() else {
            return Err(pending.value);
        };
        self.scheduled = Some(ScheduledPayload { ticket, pending });
        Ok(ticket)
    }

    pub fn admit(
        &mut self,
        value: T,
        caller_deadline: Instant,
        now: Instant,
        may_schedule: bool,
    ) -> QueueAdmission<T> {
        if caller_deadline <= now {
            return QueueAdmission::Expired(value);
        }
        let pending = PendingInvoke {
            value,
            caller_deadline,
        };
        if may_schedule && !self.active && self.scheduled.is_none() && self.waiting.is_empty() {
            return match self.schedule(pending) {
                Ok(ticket) => QueueAdmission::Start(ticket),
                Err(value) => QueueAdmission::TicketExhausted(value),
            };
        }
        if self.waiting.len() >= self.waiting_capacity {
            return QueueAdmission::Full(pending.value);
        }
        self.waiting.push_back(pending);
        if let Some(counters) = &self.counters {
            counters.enqueue();
        }
        QueueAdmission::Queued
    }

    pub fn promote_next(&mut self, now: Instant) -> QueuePromotion<T> {
        let mut promotion = QueuePromotion {
            expired: Vec::new(),
            ticket_exhausted: Vec::new(),
            scheduled: None,
        };
        if self.active || self.scheduled.is_some() {
            return promotion;
        }
        while let Some(pending) = self.waiting.pop_front() {
            if let Some(counters) = &self.counters {
                counters.dequeue(1);
            }
            if pending.caller_deadline <= now {
                promotion.expired.push(pending.value);
                continue;
            }
            match self.schedule(pending) {
                Ok(ticket) => {
                    promotion.scheduled = Some(ticket);
                    break;
                }
                Err(value) => promotion.ticket_exhausted.push(value),
            }
        }
        promotion
    }

    /// Begins an exactly-matching scheduled operation only if `enter` commits
    /// the owner-thread execution boundary. The callback runs while the
    /// scheduled payload is still owned by this queue. A rejected entry keeps
    /// the payload attached to the returned outcome so the caller can publish
    /// the right result after releasing scheduler/lifecycle locks.
    pub fn begin_with_entry(
        &mut self,
        scheduled: ScheduledInvoke,
        actual_start: Instant,
        enter: impl FnOnce(&PendingInvoke<T>) -> bool,
    ) -> BeginOutcome<T> {
        let matches = self.scheduled.as_ref().is_some_and(|entry| {
            entry.ticket.queue_id == scheduled.queue_id
                && entry.ticket.schedule_id == scheduled.schedule_id
                && scheduled.queue_id == self.queue_id
        });
        if !matches {
            return BeginOutcome::Cancelled;
        }
        let expired = self
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.pending.caller_deadline <= actual_start);
        if expired {
            let entry = self
                .scheduled
                .take()
                .expect("matching scheduled entry exists");
            return BeginOutcome::Expired(entry.pending.value);
        }
        let entered = {
            let entry = self
                .scheduled
                .as_ref()
                .expect("matching scheduled entry exists");
            enter(&entry.pending)
        };
        let entry = self
            .scheduled
            .take()
            .expect("matching scheduled entry exists");
        if !entered {
            return BeginOutcome::NotEntered(entry.pending);
        }
        self.active = true;
        BeginOutcome::Started(entry.pending)
    }

    pub fn expire(&mut self, now: Instant) -> Vec<T> {
        let mut expired = Vec::new();
        if self
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.pending.caller_deadline <= now)
        {
            expired.push(
                self.scheduled
                    .take()
                    .expect("scheduled entry exists")
                    .pending
                    .value,
            );
        }
        let waiting = self.waiting.len();
        let mut retained = VecDeque::with_capacity(self.waiting_capacity);
        while let Some(pending) = self.waiting.pop_front() {
            if pending.caller_deadline <= now {
                expired.push(pending.value);
            } else {
                retained.push_back(pending);
            }
        }
        self.waiting = retained;
        if let Some(counters) = &self.counters {
            counters.dequeue(waiting - self.waiting.len());
        }
        expired
    }

    /// Takes out the waiting work `of` names; the rest keeps its order.
    pub fn cancel_waiting(&mut self, of: impl Fn(&T) -> bool) -> Vec<T> {
        let mut cancelled = Vec::new();
        for _ in 0..self.waiting.len() {
            let Some(pending) = self.waiting.pop_front() else {
                break;
            };
            if of(&pending.value) {
                cancelled.push(pending.value);
            } else {
                self.waiting.push_back(pending);
            }
        }
        if let Some(counters) = &self.counters {
            counters.dequeue(cancelled.len());
        }
        cancelled
    }

    fn is_reclaimable(&self) -> bool {
        !self.active && self.scheduled.is_none() && self.waiting.is_empty()
    }

    pub fn finish(&mut self, now: Instant) -> Vec<T> {
        self.active = false;
        self.expire(now)
    }

    pub fn waiting_len(&self) -> usize {
        self.waiting.len()
    }

    pub fn is_active(&self) -> bool {
        self.active
    }

    pub fn is_scheduled(&self) -> bool {
        self.scheduled.is_some()
    }
}

impl<T, C: QueueCounters> Drop for PerTaskInvokeQueue<T, C> {
    fn drop(&mut self) {
        if let Some(counters) = &self.counters {
            counters.dequeue(self.waiting.len());
        }
    }
}

#[derive(Debug)]
pub enum WorkerQueueAdmission<K, T> {
    Start { key: K, scheduled: ScheduledInvoke },
    Queued,
    Expired { value: T },
    Full { value: T },
    TicketExhausted { value: T },
}

#[derive(Debug)]
pub struct WorkerPromotion<K, T> {
    pub expired: Vec<(K, T)>,
    pub ticket_exhausted: Vec<(K, T)>,
    pub scheduled: Option<(K, ScheduledInvoke)>,
}

pub struct WorkerInvokeQueue<K, T, C: QueueCounters> {
    queues: HashMap<K, PerTaskInvokeQueue<T, C>>,
    ready: VecDeque<K>,
    ready_set: HashSet<K>,
    scheduled: Option<(K, ScheduledInvoke)>,
    active: Option<(K, ScheduledInvoke)>,
    waiting_capacity: usize,
    next_queue_id: fn() -> u64,
    counters: Option<C>,
}

impl<K: Clone + Eq + Hash, T, C: QueueCounters> WorkerInvokeQueue<K, T, C> {
    pub fn new(waiting_capacity: usize, next_queue_id: fn() -> u64, counters: Option<C>) -> Self {
        Self {
            queues: HashMap::new(),
            ready: VecDeque::new(),
            ready_set: HashSet::new(),
            scheduled: None,
            active: None,
            waiting_capacity,
            next_queue_id,
            counters,
        }
    }

    pub fn admit(
        &mut self,
        key: K,
        value: T,
        caller_deadline: Instant,
        now: Instant,
    ) -> WorkerQueueAdmission<K, T> {
        let queue = self.queues.entry(key.clone()).or_insert_with(|| {
            PerTaskInvokeQueue::new(
                (self.next_queue_id)(),
                self.waiting_capacity,
                &self.counters,
            )
        });
        let may_schedule = self.active.is_none()
            && self.scheduled.is_none()
            && self.ready.is_empty()
            && !queue.is_active()
            && !queue.is_scheduled();
        match queue.admit(value, caller_deadline, now, may_schedule) {
            QueueAdmission::Start(scheduled) => {
                self.scheduled = Some((key.clone(), scheduled));
                WorkerQueueAdmission::Start { key, scheduled }
            }
            QueueAdmission::Queued => {
                self.enqueue_ready(key);
                WorkerQueueAdmission::Queued
            }
            QueueAdmission::Expired(value) => WorkerQueueAdmission::Expired { value },
            QueueAdmission::Full(value) => WorkerQueueAdmission::Full { value },
            QueueAdmission::TicketExhausted(value) => {
                WorkerQueueAdmission::TicketExhausted { value }
            }
        }
    }

    fn enqueue_ready(&mut self, key: K) {
        if self.ready_set.insert(key.clone()) {
            self.ready.push_back(key);
        }
    }

    pub fn begin_with_entry(
        &mut self,
        key: &K,
        scheduled: ScheduledInvoke,
        actual_start: Instant,
        enter: impl FnOnce(&PendingInvoke<T>) -> bool,
    ) -> BeginOutcome<T> {
        let exact_reservation = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, ticket)| scheduled_key == key && *ticket == scheduled);
        if !exact_reservation || self.active.is_some() {
            return BeginOutcome::Cancelled;
        }
        let Some(queue) = self.queues.get_mut(key) else {
            return BeginOutcome::Cancelled;
        };
        let outcome = queue.begin_with_entry(scheduled, actual_start, enter);
        if matches!(outcome, BeginOutcome::Cancelled) {
            // A stale command is not authority to release a replacement
            // reservation for the same task key.
            return outcome;
        }
        self.scheduled = None;
        if matches!(outcome, BeginOutcome::Started(_)) {
            self.active = Some((key.clone(), scheduled));
        } else if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        outcome
    }

    pub fn cancel_scheduled(&mut self, key: &K, scheduled: ScheduledInvoke) -> Option<T> {
        let exact_reservation = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, ticket)| scheduled_key == key && *ticket == scheduled);
        if !exact_reservation {
            return None;
        }
        let queue = self.queues.get_mut(key)?;
        let matches = queue
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.ticket == scheduled && scheduled.queue_id == queue.queue_id);
        if !matches {
            return None;
        }
        let pending = queue.scheduled.take()?.pending;
        self.scheduled = None;
        if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        Some(pending.value)
    }

    pub fn finish(&mut self, key: &K, scheduled: ScheduledInvoke, now: Instant) -> Vec<T> {
        let exact_reservation = self
            .active
            .as_ref()
            .is_some_and(|(active_key, ticket)| active_key == key && *ticket == scheduled);
        if !exact_reservation {
            return Vec::new();
        }
        self.active = None;
        let expired = self
            .queues
            .get_mut(key)
            .map(|queue| queue.finish(now))
            .unwrap_or_default();
        if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        expired
    }

    pub fn start_next_for_worker(&mut self, now: Instant) -> WorkerPromotion<K, T> {
        let mut promotion = WorkerPromotion {
            expired: Vec::new(),
            ticket_exhausted: Vec::new(),
            scheduled: None,
        };
        if self.active.is_some() || self.scheduled.is_some() {
            return promotion;
        }
        while let Some(key) = self.ready.pop_front() {
            self.ready_set.remove(&key);
            let Some(queue) = self.queues.get_mut(&key) else {
                continue;
            };
            let next = queue.promote_next(now);
            promotion
                .expired
                .extend(next.expired.into_iter().map(|value| (key.clone(), value)));
            promotion.ticket_exhausted.extend(
                next.ticket_exhausted
                    .into_iter()
                    .map(|value| (key.clone(), value)),
            );
            if let Some(scheduled) = next.scheduled {
                self.scheduled = Some((key.clone(), scheduled));
                promotion.scheduled = Some((key, scheduled));
                break;
            }
        }
        promotion
    }

    pub fn expire(&mut self, now: Instant) -> Vec<(K, T)> {
        let mut expired = Vec::new();
        for (key, queue) in &mut self.queues {
            expired.extend(
                queue
                    .expire(now)
                    .into_iter()
                    .map(|value| (key.clone(), value)),
            );
        }
        if self.scheduled.as_ref().is_some_and(|(key, _)| {
            self.queues
                .get(key)
                .is_none_or(|queue| !queue.is_scheduled())
        }) {
            let (key, _) = self
                .scheduled
                .take()
                .expect("scheduled reservation checked above");
            if self
                .queues
                .get(&key)
                .is_some_and(|queue| queue.waiting_len() > 0 && !queue.is_active())
            {
                self.enqueue_ready(key);
            }
        }
        expired
    }

    /// Whether the task has accepted work that may still enter: scheduled to
    /// the worker or waiting. The task's running work is not counted.
    pub fn has_unentered(&self, key: &K) -> bool {
        self.queues
            .get(key)
            .is_some_and(|queue| queue.scheduled.is_some() || !queue.waiting.is_empty())
    }

    /// The task's work that has not entered and that `of` names: its
    /// reservation scheduled to the worker but not begun (the worker then
    /// finds its command cancelled) and its waiting work. Whether the
    /// worker's reservation was freed is returned with it: other work may be
    /// scheduled then.
    pub fn cancel_not_entered(&mut self, key: &K, of: impl Fn(&T) -> bool) -> (Vec<T>, bool) {
        let mut cancelled = Vec::new();
        let scheduled = self
            .queues
            .get(key)
            .and_then(|queue| queue.scheduled.as_ref())
            .filter(|entry| of(&entry.pending.value))
            .map(|entry| entry.ticket);
        let freed = scheduled
            .and_then(|ticket| self.cancel_scheduled(key, ticket))
            .map(|value| cancelled.push(value))
            .is_some();
        cancelled.extend(self.cancel_waiting(key, of));
        (cancelled, freed)
    }

    /// Takes out the task's waiting work `of` names. A task with work left keeps its place among
    /// the ready ones.
    pub fn cancel_waiting(&mut self, key: &K, of: impl Fn(&T) -> bool) -> Vec<T> {
        let Some(queue) = self.queues.get_mut(key) else {
            return Vec::new();
        };
        let cancelled = queue.cancel_waiting(of);
        if queue.waiting_len() == 0 {
            self.ready.retain(|ready| ready != key);
            self.ready_set.remove(key);
        }
        cancelled
    }

    pub fn remove_task_if_idle(&mut self, key: &K) -> bool {
        let is_active = self
            .active
            .as_ref()
            .is_some_and(|(active_key, _)| active_key == key);
        let is_scheduled = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, _)| scheduled_key == key);
        if is_active || is_scheduled {
            return false;
        }
        let reclaimable = self
            .queues
            .get(key)
            .map(|queue| queue.is_reclaimable())
            .unwrap_or(true);
        if !reclaimable {
            return false;
        }
        self.queues.remove(key);
        self.ready.retain(|ready| ready != key);
        self.ready_set.remove(key);
        true
    }

    pub fn is_active(&self, key: &K) -> bool {
        self.active
            .as_ref()
            .is_some_and(|(active_key, _)| active_key == key)
    }
}

/// An arrival must be before an abort, and takes precedence over a timer at the same time.
pub fn can_run_arrival(at: Instant, abort_cutoff: Option<Instant>, timer: Option<Instant>) -> bool {
    abort_cutoff.is_none_or(|cutoff| at < cutoff) && timer.is_none_or(|timer| at <= timer)
}

/// A ready body runs before ordinary work only if it became ready earlier.
pub fn body_precedes(at: Instant, ordinary: Option<Instant>) -> bool {
    ordinary.is_none_or(|ordinary| at < ordinary)
}

/// The inbox boundary is exclusive. Include arrivals tied with a ready body.
pub fn arrival_boundary(
    abort_cutoff: Option<Instant>,
    body_at: Option<Instant>,
) -> Option<Instant> {
    // Instant resolves nanoseconds, so its first instant after the body bounds the tie.
    let after_body = body_at.and_then(|at| at.checked_add(Duration::from_nanos(1)));
    abort_cutoff.into_iter().chain(after_body).min()
}
