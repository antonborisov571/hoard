package lru

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func newBenchCache(b *testing.B) *Sharded {
	b.Helper()
	s := NewSharded(Options{MaxEntries: 1 << 20})
	b.Cleanup(s.Close)
	return s
}

func benchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("bench-key-%d", i)
	}
	return keys
}

func BenchmarkShardedSet(b *testing.B) {
	s := newBenchCache(b)
	keys := benchKeys(1 << 16)
	value := make([]byte, 128)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
		for pb.Next() {
			s.Set(keys[r.IntN(len(keys))], value, 0)
		}
	})
}

func BenchmarkShardedGet(b *testing.B) {
	s := newBenchCache(b)
	keys := benchKeys(1 << 16)
	value := make([]byte, 128)
	for _, k := range keys {
		s.Set(k, value, 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
		for pb.Next() {
			s.Get(keys[r.IntN(len(keys))])
		}
	})
}

func BenchmarkShardedMixed(b *testing.B) {
	s := newBenchCache(b)
	keys := benchKeys(1 << 16)
	value := make([]byte, 128)
	for _, k := range keys {
		s.Set(k, value, 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
		for pb.Next() {
			k := keys[r.IntN(len(keys))]
			if r.IntN(10) == 0 {
				s.Set(k, value, 0)
			} else {
				s.Get(k)
			}
		}
	})
}
