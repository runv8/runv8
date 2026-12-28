package diaglog

import (
	"sync"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/diag"
)

func record(level diag.Level, event string) diag.Record {
	r := diag.New(level, event)
	return r
}

// With the general tokens spent, both a group's closing and its reopening still
// have the reserved ones; the repeated group.blocked does not take them.
func TestGroupReopeningIsAdmittedAsItsClosingIs(t *testing.T) {
	w := New(Config{Component: diag.ComponentManager, Rates: Rates{ReservedRate: 0.001, ReservedBurst: 2}})
	t.Cleanup(func() { w.Close(CloseBound) })
	dropped := func(r diag.Record) bool {
		before := w.Stats().Dropped.Rate
		w.Emit(r)
		return w.Stats().Dropped.Rate != before
	}
	if !dropped(record(diag.LevelWarn, diag.EventGroupBlocked)) {
		t.Error("group.blocked passed with the general tokens spent")
	}
	if dropped(record(diag.LevelWarn, diag.EventGroupFenceSet)) {
		t.Error("group.fence_set was dropped with reserved tokens left")
	}
	if dropped(record(diag.LevelInfo, diag.EventGroupFenceClear)) {
		t.Error("group.fence_cleared was dropped with reserved tokens left")
	}
}

// stalledSink blocks every write until it is released.
type stalledSink struct {
	entered, release chan struct{}
	once             sync.Once
}

func (s *stalledSink) Write(p []byte) (int, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return len(p), nil
}

// A queue filled with INFO records still takes a group's reopening.
func TestGroupReopeningUsesTheReservedQueueSlots(t *testing.T) {
	sink := &stalledSink{entered: make(chan struct{}), release: make(chan struct{})}
	w := New(Config{Component: diag.ComponentManager, Sink: sink, Rates: ManagerRates})
	t.Cleanup(func() { w.Close(CloseBound) })
	t.Cleanup(func() { close(sink.release) })
	w.Emit(record(diag.LevelInfo, diag.EventTaskEnd))
	select {
	case <-sink.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer did not start writing")
	}
	for range QueueCap {
		w.Emit(record(diag.LevelInfo, diag.EventTaskEnd))
	}
	before := w.Stats().Dropped.Queue
	if before == 0 {
		t.Fatal("the queue did not fill")
	}
	w.Emit(record(diag.LevelInfo, diag.EventGroupFenceClear))
	if after := w.Stats().Dropped.Queue; after != before {
		t.Error("group.fence_cleared was dropped with reserved slots free")
	}
}
