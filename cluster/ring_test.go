package cluster

import (
	"fmt"
	"testing"
)

func testKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:%d:profile", i)
	}
	return keys
}

func TestRingPrimaryDeterministic(t *testing.T) {
	tests := []struct {
		name  string
		nodes []string
	}{
		{"single node", []string{"a:1"}},
		{"three nodes", []string{"a:1", "b:1", "c:1"}},
		{"five nodes", []string{"a:1", "b:1", "c:1", "d:1", "e:1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r1 := NewRing(0, tt.nodes...)
			r2 := NewRing(0, tt.nodes...)
			for _, key := range testKeys(200) {
				if r1.Primary(key) != r2.Primary(key) {
					t.Fatalf("Primary(%q) differs between identical rings", key)
				}
			}
		})
	}
}

func TestRingDistribution(t *testing.T) {
	nodes := []string{"a:1", "b:1", "c:1"}
	r := NewRing(0, nodes...)
	counts := make(map[string]int)
	keys := testKeys(30000)
	for _, key := range keys {
		counts[r.Primary(key)]++
	}
	want := len(keys) / len(nodes)
	for _, node := range nodes {
		got := counts[node]
		if got < want/2 || got > want*2 {
			t.Errorf("node %s owns %d keys, want around %d", node, got, want)
		}
	}
}

func TestRingStabilityOnNodeAdd(t *testing.T) {
	before := NewRing(0, "a:1", "b:1", "c:1")
	after := NewRing(0, "a:1", "b:1", "c:1", "d:1")
	keys := testKeys(10000)
	moved := 0
	for _, key := range keys {
		b, a := before.Primary(key), after.Primary(key)
		if b != a {
			moved++
			if a != "d:1" {
				t.Fatalf("key %q moved from %s to %s, not to the new node", key, b, a)
			}
		}
	}
	if limit := len(keys) / 2; moved > limit {
		t.Errorf("adding one node moved %d of %d keys, want <= %d", moved, len(keys), limit)
	}
	if moved == 0 {
		t.Error("adding a node moved no keys, ring looks static")
	}
}

func TestRingPrimaryReplica(t *testing.T) {
	tests := []struct {
		name        string
		nodes       []string
		wantReplica bool
	}{
		{"single node has no replica", []string{"a:1"}, false},
		{"two nodes", []string{"a:1", "b:1"}, true},
		{"three nodes", []string{"a:1", "b:1", "c:1"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewRing(0, tt.nodes...)
			for _, key := range testKeys(500) {
				primary, replica := r.PrimaryReplica(key)
				if primary == "" {
					t.Fatalf("PrimaryReplica(%q) primary is empty", key)
				}
				if tt.wantReplica && (replica == "" || replica == primary) {
					t.Fatalf("PrimaryReplica(%q) = (%s, %s), want distinct replica", key, primary, replica)
				}
				if !tt.wantReplica && replica != "" {
					t.Fatalf("PrimaryReplica(%q) replica = %s, want empty", key, replica)
				}
			}
		})
	}
}

func TestRingEmpty(t *testing.T) {
	r := NewRing(0)
	if got := r.Primary("k"); got != "" {
		t.Errorf("Primary on empty ring = %q, want empty", got)
	}
	p, s := r.PrimaryReplica("k")
	if p != "" || s != "" {
		t.Errorf("PrimaryReplica on empty ring = (%q, %q), want empty", p, s)
	}
}

func TestRingAddIdempotent(t *testing.T) {
	r := NewRing(0, "a:1", "b:1")
	r.Add("a:1")
	if got := len(r.Nodes()); got != 2 {
		t.Errorf("Nodes() len = %d, want 2", got)
	}
	if got := len(r.points); got != 2*r.vnodes {
		t.Errorf("ring points = %d, want %d", got, 2*r.vnodes)
	}
}
