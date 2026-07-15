package lru

import (
	"fmt"
	"testing"
	"time"
)

func TestEvictionOrder(t *testing.T) {
	tests := []struct {
		name    string
		max     int
		ops     func(c *Cache)
		want    []string
		wantOut []string
	}{
		{
			name: "oldest evicted first",
			max:  2,
			ops: func(c *Cache) {
				c.Set("a", []byte("1"), 0)
				c.Set("b", []byte("2"), 0)
				c.Set("c", []byte("3"), 0)
			},
			want:    []string{"b", "c"},
			wantOut: []string{"a"},
		},
		{
			name: "get refreshes recency",
			max:  2,
			ops: func(c *Cache) {
				c.Set("a", []byte("1"), 0)
				c.Set("b", []byte("2"), 0)
				c.Get("a")
				c.Set("c", []byte("3"), 0)
			},
			want:    []string{"a", "c"},
			wantOut: []string{"b"},
		},
		{
			name: "set refreshes recency",
			max:  2,
			ops: func(c *Cache) {
				c.Set("a", []byte("1"), 0)
				c.Set("b", []byte("2"), 0)
				c.Set("a", []byte("1x"), 0)
				c.Set("c", []byte("3"), 0)
			},
			want:    []string{"a", "c"},
			wantOut: []string{"b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(Options{MaxEntries: tt.max})
			tt.ops(c)
			for _, k := range tt.want {
				if _, ok := c.Get(k); !ok {
					t.Errorf("key %q missing, want present", k)
				}
			}
			for _, k := range tt.wantOut {
				if _, ok := c.Get(k); ok {
					t.Errorf("key %q present, want evicted", k)
				}
			}
		})
	}
}

func TestByteCapacity(t *testing.T) {
	tests := []struct {
		name     string
		maxBytes int64
		sets     map[string]int
		wantMax  int64
	}{
		{"tight limit", 20, map[string]int{"a": 9, "b": 9, "c": 9}, 20},
		{"single oversized entry evicts rest", 15, map[string]int{"a": 5, "b": 12}, 15},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(Options{MaxBytes: tt.maxBytes})
			for k, n := range tt.sets {
				c.Set(k, make([]byte, n), 0)
			}
			if got := c.Bytes(); got > tt.wantMax {
				t.Errorf("Bytes() = %d, want <= %d", got, tt.wantMax)
			}
		})
	}
}

func TestTTL(t *testing.T) {
	tests := []struct {
		name       string
		defaultTTL time.Duration
		ttl        time.Duration
		wait       time.Duration
		wantHit    bool
	}{
		{"fresh entry hits", 0, time.Minute, 0, true},
		{"expired entry misses", 0, 10 * time.Millisecond, 30 * time.Millisecond, false},
		{"default ttl applies", 10 * time.Millisecond, 0, 30 * time.Millisecond, false},
		{"zero ttl never expires", 0, 0, 30 * time.Millisecond, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(Options{DefaultTTL: tt.defaultTTL})
			c.Set("k", []byte("v"), tt.ttl)
			time.Sleep(tt.wait)
			if _, ok := c.Get("k"); ok != tt.wantHit {
				t.Errorf("Get after %v: hit = %v, want %v", tt.wait, ok, tt.wantHit)
			}
		})
	}
}

func TestDelete(t *testing.T) {
	c := New(Options{})
	c.Set("k", []byte("v"), 0)
	if !c.Delete("k") {
		t.Error("Delete existing = false, want true")
	}
	if c.Delete("k") {
		t.Error("Delete missing = true, want false")
	}
	if got := c.Bytes(); got != 0 {
		t.Errorf("Bytes after delete = %d, want 0", got)
	}
}

func TestEvictionCallback(t *testing.T) {
	type evt struct {
		key    string
		reason EvictionReason
	}
	var events []evt
	c := New(Options{
		MaxEntries: 1,
		OnEvict: func(key string, _ []byte, reason EvictionReason) {
			events = append(events, evt{key, reason})
		},
	})
	c.Set("a", []byte("1"), 0)
	c.Set("b", []byte("2"), 0)
	c.Delete("b")
	c.Set("c", []byte("3"), time.Nanosecond)
	time.Sleep(time.Millisecond)
	c.Get("c")
	want := []evt{
		{"a", ReasonCapacity},
		{"b", ReasonDeleted},
		{"c", ReasonExpired},
	}
	if len(events) != len(want) {
		t.Fatalf("got %d events %v, want %d", len(events), events, len(want))
	}
	for i, w := range want {
		if events[i] != w {
			t.Errorf("event[%d] = %v, want %v", i, events[i], w)
		}
	}
}

func TestStatsCounters(t *testing.T) {
	c := New(Options{MaxEntries: 2})
	c.Set("a", []byte("1"), 0)
	c.Set("b", []byte("2"), 0)
	c.Set("c", []byte("3"), 0)
	c.Get("b")
	c.Get("c")
	c.Get("a")
	c.Get("nope")
	s := c.Stats()
	if s.Hits != 2 {
		t.Errorf("Hits = %d, want 2", s.Hits)
	}
	if s.Misses != 2 {
		t.Errorf("Misses = %d, want 2", s.Misses)
	}
	if s.Evictions != 1 {
		t.Errorf("Evictions = %d, want 1", s.Evictions)
	}
	if s.Entries != 2 {
		t.Errorf("Entries = %d, want 2", s.Entries)
	}
}

func TestSweep(t *testing.T) {
	c := New(Options{})
	c.Set("short", []byte("v"), 5*time.Millisecond)
	c.Set("long", []byte("v"), time.Hour)
	time.Sleep(20 * time.Millisecond)
	if got := c.Sweep(); got != 1 {
		t.Errorf("Sweep() = %d, want 1", got)
	}
	if c.Len() != 1 {
		t.Errorf("Len after sweep = %d, want 1", c.Len())
	}
}

func TestShardedBasic(t *testing.T) {
	s := NewSharded(Options{MaxEntries: NumShards * 4})
	defer s.Close()
	const n = 1000
	for i := range n {
		s.Set(fmt.Sprintf("key-%d", i), []byte("value"), 0)
	}
	if s.Len() == 0 || s.Len() > n {
		t.Errorf("Len = %d, want in (0, %d]", s.Len(), n)
	}
	st := s.Stats()
	if st.Entries != s.Len() {
		t.Errorf("Stats.Entries = %d, want %d", st.Entries, s.Len())
	}
}

func TestShardedSweeper(t *testing.T) {
	s := NewSharded(Options{SweepInterval: 10 * time.Millisecond})
	defer s.Close()
	for i := range 100 {
		s.Set(fmt.Sprintf("key-%d", i), []byte("v"), 5*time.Millisecond)
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.Len() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := s.Len(); got != 0 {
		t.Errorf("Len after sweeper = %d, want 0", got)
	}
}
