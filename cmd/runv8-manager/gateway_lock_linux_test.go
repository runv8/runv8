//go:build linux && amd64

package main

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// A Gateway instance's lock is kept only while a call holds or waits for it.
func TestGatewayLocksAreForgotten(t *testing.T) {
	h := &placementHandler{}
	kept := func() int { return reflect.ValueOf(&h.unitLocks).Elem().FieldByName("named").Len() }
	hold, err := h.lockGateway(context.Background(), "instance")
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := h.lockGateway(cancelled, "instance"); !errors.Is(err, context.Canceled) {
		t.Fatalf("lockGateway of a held instance: %v", err)
	}
	if kept() != 1 {
		t.Fatalf("%d locks kept while one is held", kept())
	}
	hold.unlock()
	if kept() != 0 {
		t.Fatalf("%d locks kept", kept())
	}
}
