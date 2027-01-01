package taskservice

import (
	"context"
	"sync"
	"time"

	tasktypes "github.com/containerd/containerd/api/types/task"

	"github.com/runv8/runv8/internal/adapters/linux/stdio"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// taskOutput is a task's output and its end. Service.outputs, the one place a
// request finds it by the task's key, holds it from when the task's Create is
// sent to the Manager until no task holds it any more and it has ended.
type taskOutput struct {
	// sink is nil without FIFOs.
	sink *stdio.Sink
	// drops is the task's own breakdown of its drops.
	drops taskDrops
	// ending: the end has begun. Under Service.mu.
	ending bool
	// gone: no task holds the output any more: the task was forgotten, or its
	// Create registered none. Under Service.mu.
	gone bool
	// done is closed once the output has ended.
	done chan struct{}
	// unwritten records once what of the task's records no FIFO took.
	unwritten sync.Once
}

func newTaskOutput(sink *stdio.Sink) *taskOutput {
	return &taskOutput{sink: sink, done: make(chan struct{})}
}

// outputKey is the key of the task of the Create sent under sequence.
func (s *Service) outputKey(taskID string, sequence uint64) api.TaskKey {
	return api.TaskKey{TaskID: taskID, Generation: api.Generation{BootID: s.owner.BootID, OwnerSession: s.owner.Session, CreateSequence: sequence}}
}

// entryLocked is the registered task of key; nil if there is none.
func (s *Service) entryLocked(key api.TaskKey) *taskEntry {
	if entry := s.tasks[key.TaskID]; entry != nil && entry.key == key {
		return entry
	}
	return nil
}

// seeSnapshot takes what a Manager snapshot says of a task: its state, and a
// confirmed exit, which ends its output. Every snapshot the Manager's State and
// LookupTask answer goes through it, so the end does not depend on who asked or
// whether the answer reaches them.
func (s *Service) seeSnapshot(snapshot api.Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// statusForManager projects the forward-only Created, Running and Stopped
	// states in enum order. A delayed reply cannot undo an exit.
	state := statusForManager(snapshot.State)
	if entry := s.entryLocked(snapshot.Key); entry != nil && state != tasktypes.Status_UNKNOWN && state > entry.observedState {
		entry.observedState = state
	}
	if snapshot.Exit != nil && snapshot.Exit.Confirmed {
		s.endOutputLocked(snapshot.Key, s.outputs[snapshot.Key], snapshot.Exit)
	}
}

// endOutputLocked begins the end of out, the output of key's task, once. It is
// called when the task's exit is confirmed and before the task is forgotten;
// the first call decides, so each passes the exit it knows. The deadlines count
// from that call.
func (s *Service) endOutputLocked(key api.TaskKey, out *taskOutput, exit *api.Exit) {
	if out == nil || out.ending {
		return
	}
	out.ending = true
	if out.sink == nil {
		close(out.done)
		return
	}
	start := time.Now()
	graceEnd := start.Add(s.outputGrace)
	deadline := graceEnd.Add(s.outputDrainBudget)
	last, known := uint64(0), exit != nil && exit.LogSeq != nil
	if known {
		last = *exit.LogSeq
		// The records still on their way may arrive until half the budget
		// is left for writing them.
		graceEnd = start.Add((s.outputGrace + s.outputDrainBudget) / 2)
	}
	go s.finishOutput(key, out, last, known, graceEnd, deadline)
}

var closedOutput = func() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// finishTaskOutput begins the end of the output of key's task, if it has not
// begun, and returns the channel closed when it has ended.
func (s *Service) finishTaskOutput(key api.TaskKey, exit *api.Exit) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.outputs[key]
	if out == nil {
		return closedOutput
	}
	s.endOutputLocked(key, out, exit)
	return out.done
}

// awaitTaskOutput waits, until ctx ends, for an end of the output of key's task
// that has begun.
func (s *Service) awaitTaskOutput(ctx context.Context, key api.TaskKey) {
	s.mu.Lock()
	out := s.outputs[key]
	ending := out != nil && out.ending
	s.mu.Unlock()
	if !ending {
		return
	}
	select {
	case <-out.done:
	case <-ctx.Done():
	}
}

// awaitEarlierOutputs waits, until ctx ends, for the outputs still ending of
// earlier tasks of taskID. The caller holds the task's transition, and no
// earlier task or pending Create of that ID is left, so each of them has begun
// to end. It answers the request's end also when the last of them ended as the
// request did: a request that has ended when the wait is over opens no FIFO.
func (s *Service) awaitEarlierOutputs(ctx context.Context, taskID string) error {
	var ending []<-chan struct{}
	s.mu.Lock()
	for key, out := range s.outputs {
		if key.TaskID == taskID {
			ending = append(ending, out.done)
		}
	}
	s.mu.Unlock()
	for _, done := range ending {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// A select takes either of two ready channels, and ctx's own timer can fire
	// after its deadline.
	return requestEnded(ctx)
}

// releaseOutput records that no task holds out, the output of key's task, any
// more: the task was forgotten, or its Create registered none. An output that
// is registered ends as after an exit: its task may have run and logged, so an
// end that has not begun begins here, with no number known for the last record,
// and until it has ended the output stays where records and waiters find it.
// One that is not registered, as of a Create never sent, is closed at once. out
// is nil if there is none.
func (s *Service) releaseOutput(key api.TaskKey, out *taskOutput) {
	if out == nil {
		return
	}
	s.mu.Lock()
	if s.outputs[key] != out {
		s.mu.Unlock()
		if out.sink != nil {
			_ = out.sink.Close()
		}
		return
	}
	defer s.mu.Unlock()
	s.releaseOutputLocked(key, out)
}

// releaseOutputLocked is releaseOutput of a registered output.
func (s *Service) releaseOutputLocked(key api.TaskKey, out *taskOutput) {
	out.gone = true
	s.endOutputLocked(key, out, nil)
	s.dropOutputLocked(key, out)
}

// dropOutputLocked forgets the output of key's task once it has ended and no
// task holds it.
func (s *Service) dropOutputLocked(key api.TaskKey, out *taskOutput) {
	select {
	case <-out.done:
	default:
		return
	}
	if out.gone && s.outputs[key] == out {
		delete(s.outputs, key)
	}
}

// recordUnwritten records, once the sink has ended and once per task, the
// task's lost records whose report no FIFO took.
func (s *Service) recordUnwritten(out *taskOutput) {
	select {
	case <-out.sink.Done():
	default:
		return
	}
	out.unwritten.Do(func() {
		s.countLogDrop(dropNoLog, &out.drops, out.sink.Unwritten())
	})
}

// outputArrivalPoll is how often the finishing looks whether the task's last
// record has reached the sink; outputArrivalStall is how long it waits while
// none of the task's records arrives: a last record lost on the way never
// arrives, and the loss is reported at the end all the same.
const (
	outputArrivalPoll  = 5 * time.Millisecond
	outputArrivalStall = 100 * time.Millisecond
)

// finishOutput waits for the task's records that follow its exit - until the
// last one has reached the sink when its number is known, or none has arrived
// for outputArrivalStall, else for the grace window - lets forwardEvents route the task's records it already holds, and
// finishes the sink with the last number, all by one deadline. Whatever ends
// a wait (the deadline, the sink closed elsewhere, the forwarder gone), the
// sink is finished and its end awaited, so its writers are always closed. The
// output of a task released meanwhile is forgotten here, at the end.
func (s *Service) finishOutput(key api.TaskKey, out *taskOutput, last uint64, known bool, graceEnd, deadline time.Time) {
	sink := out.sink
	expiry, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	sinkDone := sink.Done()
	if grace := time.Until(graceEnd); grace > 0 {
		timer := time.NewTimer(grace)
		poll := time.NewTicker(outputArrivalPoll)
		passed, moved := sink.Passed(), time.Now()
	wait:
		for !known || passed < last {
			select {
			case <-timer.C:
				break wait
			case <-sinkDone:
				break wait
			case <-expiry.Done():
				break wait
			case <-poll.C:
				if !known {
					continue
				}
				s.awaitForwardedEvents(key, sinkDone, expiry.Done())
				if now := sink.Passed(); now != passed {
					passed, moved = now, time.Now()
				} else if time.Since(moved) >= outputArrivalStall {
					break wait
				}
			}
		}
		poll.Stop()
		timer.Stop()
	}
	s.awaitForwardedEvents(key, sinkDone, expiry.Done())
	sink.Finish(deadline, last, known)
	<-sinkDone
	s.recordUnwritten(out)
	// done is closed in the hold that looks whether the task was released:
	// releaseOutput reads both under s.mu, so one of the two forgets the output.
	s.mu.Lock()
	defer s.mu.Unlock()
	close(out.done)
	s.dropOutputLocked(key, out)
}
