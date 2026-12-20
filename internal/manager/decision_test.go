package manager

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/fsguard"
)

// TestDecide fixes where a shared Pod runs: the policy's range, narrowed (never
// widened) by the Pod's annotation, and alone when what the range needs is
// missing.
func TestDecide(t *testing.T) {
	const sandbox = "sandbox0"
	pod := func(namespace, hostGroup string) bundle.Bundle {
		return bundle.Bundle{Namespace: namespace, HostGroup: hostGroup}
	}
	nsScope := func(namespace string) string { return groupHash("scope", GroupByNamespace, namespace) }
	cases := []struct {
		name    string
		mode    string
		loaded  bundle.Bundle
		want    Decision
		refused bool
	}{
		{"no policy value is one Pod", "", pod("a", "x"), Decision{Scope: sandbox, Group: sandbox}, false},
		{"pod", GroupByPod, pod("a", "x"), Decision{Scope: sandbox, Group: sandbox}, false},
		{"node: every Pod (no annotation, or host-group \"\", is unspecified)", GroupByNode, pod("a", ""), Decision{Scope: "node", Group: "node"}, false},
		{"node: another namespace shares", GroupByNode, pod("b", ""), Decision{Scope: "node", Group: "node"}, false},
		{"node: no namespace needed", GroupByNode, pod("", ""), Decision{Scope: "node", Group: "node"}, false},
		{"node: the annotation narrows the group, not the scope", GroupByNode, pod("a", "x"), Decision{Scope: "node", Group: groupHash("node", "", "x")}, false},
		{"node: the annotation joins other namespaces", GroupByNode, pod("b", "x"), Decision{Scope: "node", Group: groupHash("node", "", "x")}, false},
		{"namespace", GroupByNamespace, pod("a", ""), Decision{Scope: nsScope("a"), Group: groupHash("namespace", "a", "")}, false},
		{"namespace: the annotation narrows the group, not the scope", GroupByNamespace, pod("a", "x"), Decision{Scope: nsScope("a"), Group: groupHash("namespace", "a", "x")}, false},
		{"namespace: no namespace is alone", GroupByNamespace, pod("", "x"), Decision{Scope: sandbox, Group: sandbox}, false},
		{"image is the node's range with apps by module", GroupByImage, pod("a", ""), Decision{Scope: "node", Group: "node", ByImage: true}, false},
		{"image: the annotation narrows the group like node", GroupByImage, pod("a", "x"), Decision{Scope: "node", Group: groupHash("node", "", "x"), ByImage: true}, false},
		{"an unknown policy value is refused", "runtimeclass", pod("a", ""), Decision{}, true},
		{"annotation is no policy value", "annotation", pod("a", "x"), Decision{}, true},
	}
	for _, c := range cases {
		got, err := Decide(c.mode, sandbox, c.loaded)
		if c.refused {
			if err == nil {
				t.Errorf("%s: decided %+v, want a refusal", c.name, got)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		}
		if !fsguard.ValidID(got.Group) || !fsguard.ValidID(got.Scope) {
			t.Errorf("%s: %+v holds a name that is not a valid ID", c.name, got)
		}
	}
}

// What a Pod writes (the annotation) never makes a Gateway: for every value of
// it, in every range, the Gateway's name is the one of the range, and only the
// group inside differs.
func TestAnnotationNeverNamesAGateway(t *testing.T) {
	for _, mode := range []string{GroupByPod, GroupByNode, GroupByNamespace, GroupByImage} {
		for _, nodeWide := range []bool{false, true} {
			instances := map[string]bool{}
			groups := map[string]bool{}
			for i := 0; i < 50; i++ {
				d, err := Decide(mode, "sandbox0", bundle.Bundle{Namespace: "a", HostGroup: fmt.Sprintf("value-%d", i)})
				if err != nil {
					t.Fatal(err)
				}
				instances[GatewayInstance(nodeWide, d)] = true
				groups[d.Group] = true
			}
			if len(instances) != 1 {
				t.Errorf("%s (node-wide %v): %d Gateways for one Pod's 50 annotation values, want 1", mode, nodeWide, len(instances))
			}
			wantGroups := 50
			if mode == GroupByPod {
				wantGroups = 1 // a Pod alone has no group to split
			}
			if len(groups) != wantGroups {
				t.Errorf("%s: %d groups for 50 annotation values, want %d", mode, len(groups), wantGroups)
			}
		}
	}
}

// Pods of different ranges never share a group, whatever their namespace or
// annotation spell: this is what keeps a namespace name or an annotation value
// from naming another's group.
func TestDecideGroupsAreInjective(t *testing.T) {
	type input struct{ mode, namespace, hostGroup string }
	inputs := []input{
		{GroupByNode, "", "x"}, {GroupByNode, "", "y"}, {GroupByNode, "", "node"},
		{GroupByNamespace, "a", ""}, {GroupByNamespace, "a", "x"}, {GroupByNamespace, "a-x", ""},
		{GroupByNamespace, "b", ""}, {GroupByNamespace, "ab", ""}, {GroupByNamespace, "a", "b"},
		{GroupByNamespace, "ab", "c"}, {GroupByNamespace, "a", "bc"}, {GroupByNamespace, "a\x00b", ""},
		{GroupByNamespace, strings.Repeat("a", 63), ""}, {GroupByNamespace, strings.Repeat("a", 63), "x"},
		{GroupByNamespace, "node", ""},
	}
	groups, scopes := map[string]input{}, map[string]string{}
	for _, in := range inputs {
		decision, err := Decide(in.mode, "sandbox0", bundle.Bundle{Namespace: in.namespace, HostGroup: in.hostGroup})
		if err != nil {
			t.Fatalf("%+v: %v", in, err)
		}
		if other, dup := groups[decision.Group]; dup {
			t.Errorf("%+v and %+v share the group %q", in, other, decision.Group)
		}
		groups[decision.Group] = in
		if in.mode == GroupByNamespace {
			if other, dup := scopes[decision.Scope]; dup && other != in.namespace {
				t.Errorf("namespaces %q and %q share the scope %q", in.namespace, other, decision.Scope)
			}
			scopes[decision.Scope] = in.namespace
		}
	}
}

func TestGatewayInstance(t *testing.T) {
	decide := func(mode, namespace string) Decision {
		d, err := Decide(mode, "sandbox0", bundle.Bundle{Namespace: namespace})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	a, b := decide(GroupByNamespace, "a"), decide(GroupByNamespace, "b")
	cases := []struct {
		name      string
		left      string
		right     string
		wantEqual bool
	}{
		{"one namespace, one Gateway", GatewayInstance(false, a), GatewayInstance(false, a), true},
		{"two namespaces, two Gateways", GatewayInstance(false, a), GatewayInstance(false, b), false},
		{"node scope: one Gateway", GatewayInstance(true, a), GatewayInstance(true, b), true},
		{"a Gateway for the node under node and under image", GatewayInstance(false, decide(GroupByNode, "a")), GatewayInstance(false, decide(GroupByImage, "b")), true},
		{"the node's Gateway is not a namespace's", GatewayInstance(false, decide(GroupByNode, "a")), GatewayInstance(false, a), false},
		{"a Pod alone has a Gateway of its own", GatewayInstance(false, decide(GroupByPod, "a")), GatewayInstance(false, decide(GroupByNode, "a")), false},
	}
	for _, c := range cases {
		if (c.left == c.right) != c.wantEqual {
			t.Errorf("%s: %s vs %s", c.name, c.left, c.right)
		}
		if len(c.left) != 32 || strings.Trim(c.left, "0123456789abcdef") != "" {
			t.Errorf("%s: %q is not 32 hex digits", c.name, c.left)
		}
	}
}

// The apps of an image-grouped sandbox are grouped by module inside the
// sandbox's group, so a Pod of another group never shares their Host.
func TestImageGroup(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	node, split := groupHash("node", "", "x"), "node"
	seen := map[string]string{}
	for name, group := range map[string]string{"node": split, "annotation": node} {
		for _, d := range []string{digest, digest[:63] + "0"} {
			g := imageGroup(group, d)
			if !fsguard.ValidID(g) {
				t.Errorf("%s: %q is not a valid ID", name, g)
			}
			if other, dup := seen[g]; dup {
				t.Errorf("%s and %s share the app group %q", name, other, g)
			}
			seen[g] = name
		}
	}
}

func TestValidGroupBy(t *testing.T) {
	for mode, want := range map[string]bool{
		"pod": true, "node": true, "namespace": true, "image": true,
		"": false, "runtimeclass": false, "annotation": false, "Node": false, "cluster": false,
	} {
		if ValidGroupBy(mode) != want {
			t.Errorf("ValidGroupBy(%q) = %v, want %v", mode, !want, want)
		}
	}
}

// A Manager behind a Gateway takes the Decision it is handed and decides no
// other; one that decides refuses a Decision handed to it.
func TestManagerDecide(t *testing.T) {
	const sandbox = "sandbox0"
	request := BootstrapEnsureTaskServiceRequest{SandboxID: sandbox}
	loaded := bundle.Bundle{Namespace: "a"}
	handed := Decision{Group: groupHash("namespace", "a", "")}
	m := &Manager{cfg: Config{GroupBy: GroupByNode}}
	cases := []struct {
		name    string
		placed  *Decision
		gateway bool
		want    Decision
		refused bool
	}{
		{"this Manager decides", nil, false, Decision{Scope: "node", Group: "node"}, false},
		{"a Gateway takes the handed Decision, not its own policy", &handed, true, handed, false},
		{"a Gateway without a Decision", nil, true, Decision{}, true},
		{"a Decision handed to a Manager that decides", &handed, false, Decision{}, true},
		{"a handed group that is no ID", &Decision{Group: "a/b"}, true, Decision{}, true},
		{"a handed image Decision", &Decision{Group: "node", ByImage: true}, true, Decision{Group: "node", ByImage: true}, false},
	}
	for _, c := range cases {
		got, err := m.decide(request, loaded, c.placed, c.gateway)
		if (err != nil) != c.refused || !c.refused && got != c.want {
			t.Errorf("%s: %+v, %v; want %+v (refused %v)", c.name, got, err, c.want, c.refused)
		}
	}
}

// A sandbox is decided once: a request takes the reservation's stored Decision when there is
// one, and decides only when there is none. ensureTaskService holds s.mu from decisionLocked
// to the registration of the reservation, which these tests repeat.
func TestDecisionLocked(t *testing.T) {
	const sandbox = "sandbox0"
	newServer := func() *IPCServer {
		return &IPCServer{manager: &Manager{}, bootstrap: map[string]*taskServiceBootstrapState{}}
	}
	// request is one call of ensureTaskService for the Pod with the annotation hostGroup: it
	// decides by the node policy (counted in decisions) and reserves when nobody has.
	request := func(s *IPCServer, hostGroup string, decisions *atomic.Int32) (Decision, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		d, err := s.decisionLocked(sandbox, func() (Decision, error) {
			decisions.Add(1)
			return Decide(GroupByNode, sandbox, bundle.Bundle{Namespace: "a", HostGroup: hostGroup})
		})
		if err == nil && s.bootstrap[sandbox] == nil {
			state := newTaskServiceBootstrapState(sandbox)
			state.group, state.byImage = d.Group, d.ByImage
			s.bootstrap[sandbox] = state
		}
		return d, err
	}
	t.Run("the first call decides", func(t *testing.T) {
		var decisions atomic.Int32
		got, err := request(newServer(), "x", &decisions)
		if want := (Decision{Scope: "node", Group: groupHash("node", "", "x")}); err != nil || got != want || decisions.Load() != 1 {
			t.Errorf("got %+v, %v after %d decisions; want %+v after 1", got, err, decisions.Load(), want)
		}
	})
	t.Run("a retransmit takes the stored Decision, whatever the annotation says by then", func(t *testing.T) {
		s := newServer()
		var decisions atomic.Int32
		first, err := request(s, "x", &decisions)
		if err != nil {
			t.Fatal(err)
		}
		for _, hostGroup := range []string{"x", "y", ""} {
			got, err := request(s, hostGroup, &decisions)
			if err != nil || got.Group != first.Group || got.ByImage != first.ByImage {
				t.Errorf("annotation %q: got %+v, %v; want the stored %+v", hostGroup, got, err, first)
			}
		}
		if decisions.Load() != 1 {
			t.Errorf("%d decisions for one sandbox, want 1", decisions.Load())
		}
	})
	t.Run("a stored Decision is used even when decide could not decide again", func(t *testing.T) {
		s := newServer()
		stored := newTaskServiceBootstrapState(sandbox)
		stored.group, stored.byImage = "node", true
		s.bootstrap[sandbox] = stored
		s.mu.Lock()
		got, err := s.decisionLocked(sandbox, func() (Decision, error) { return Decision{}, ErrInvalidConfig })
		s.mu.Unlock()
		if err != nil || got != (Decision{Group: "node", ByImage: true}) {
			t.Errorf("got %+v, %v; want the stored Decision", got, err)
		}
	})
	t.Run("no reservation and a refusal to decide is a refusal", func(t *testing.T) {
		s := newServer()
		s.mu.Lock()
		_, err := s.decisionLocked(sandbox, func() (Decision, error) { return Decision{}, ErrInvalidConfig })
		s.mu.Unlock()
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("err = %v, want ErrInvalidConfig", err)
		}
	})
	t.Run("concurrent requests with different annotations decide once and agree", func(t *testing.T) {
		s := newServer()
		var decisions atomic.Int32
		var wg sync.WaitGroup
		results := make([]Decision, 64)
		for i := range results {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d, err := request(s, fmt.Sprintf("value-%d", i), &decisions)
				if err != nil {
					t.Error(err)
				}
				results[i] = d
			}()
		}
		wg.Wait()
		if decisions.Load() != 1 {
			t.Errorf("%d decisions for one sandbox, want 1", decisions.Load())
		}
		for i, d := range results {
			if d.Group != results[0].Group || d.ByImage != results[0].ByImage {
				t.Fatalf("request %d got %+v, request 0 got %+v", i, d, results[0])
			}
		}
	})
}
