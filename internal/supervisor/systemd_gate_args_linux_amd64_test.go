package supervisor

import (
	"reflect"
	"testing"
)

func TestWithListenerDescriptors(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want []string
		ok   bool
	}{
		{"the flag is given its two numbers", []string{"--control-socket", "/c", managedListenersFlag}, []string{"--control-socket", "/c", managedListenersFlag + "=10,11"}, true},
		{"the flag among other arguments", []string{managedListenersFlag, "--worker-count", "1"}, []string{managedListenersFlag + "=10,11", "--worker-count", "1"}, true},
		{"no flag: nothing to name them to", []string{"--control-socket", "/c"}, nil, false},
		{"no arguments", nil, nil, false},
		{"the flag twice", []string{managedListenersFlag, managedListenersFlag}, nil, false},
		{"a flag already named is not the bare flag", []string{managedListenersFlag + "=6,7"}, nil, false},
	}
	for _, c := range cases {
		original := append([]string(nil), c.args...)
		got, ok := withListenerDescriptors(c.args, 10, 11)
		// Only a success has arguments to use; a refusal's are not read.
		if ok != c.ok || ok && !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, %v; want %v, %v", c.name, got, ok, c.want, c.ok)
		}
		if !reflect.DeepEqual(c.args, original) && !(len(c.args) == 0 && len(original) == 0) {
			t.Errorf("%s: the caller's arguments were changed: %v", c.name, c.args)
		}
	}
}
