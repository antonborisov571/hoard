package cluster

import (
	"strconv"
	"testing"

	"github.com/antonborisov571/hoard/api/hoardpb"
)

func TestReplicatorDropOldest(t *testing.T) {
	tests := []struct {
		name        string
		queueSize   int
		enqueued    int
		wantDropped uint64
		wantKept    []string
	}{
		{"no overflow", 4, 3, 0, []string{"k0", "k1", "k2"}},
		{"one dropped", 2, 3, 1, []string{"k1", "k2"}},
		{"half dropped", 2, 4, 2, []string{"k2", "k3"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &replicator{queue: make(chan repTask, tt.queueSize)}
			for i := range tt.enqueued {
				r.enqueue(repTask{
					target: "peer:1",
					req:    &hoardpb.ReplicateRequest{Key: "k" + strconv.Itoa(i)},
				})
			}
			if got := r.dropped.Load(); got != tt.wantDropped {
				t.Errorf("dropped = %d, want %d", got, tt.wantDropped)
			}
			close(r.queue)
			var kept []string
			for task := range r.queue {
				kept = append(kept, task.req.GetKey())
			}
			if len(kept) != len(tt.wantKept) {
				t.Fatalf("kept %v, want %v", kept, tt.wantKept)
			}
			for i, k := range tt.wantKept {
				if kept[i] != k {
					t.Errorf("kept[%d] = %s, want %s", i, kept[i], k)
				}
			}
		})
	}
}
