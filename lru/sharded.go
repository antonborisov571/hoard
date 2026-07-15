package lru

import (
	"hash/maphash"
	"sync"
	"time"
)

// NumShards is the fixed shard count of a Sharded cache.
const NumShards = 256

var seed = maphash.MakeSeed()

// Sharded splits keys across 256 independently locked LRU shards.
type Sharded struct {
	shards   [NumShards]*Cache
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// NewSharded builds a sharded cache, dividing capacity limits evenly across shards.
func NewSharded(opts Options) *Sharded {
	shardOpts := opts
	if opts.MaxBytes > 0 {
		shardOpts.MaxBytes = max(opts.MaxBytes/NumShards, 1)
	}
	if opts.MaxEntries > 0 {
		shardOpts.MaxEntries = max(opts.MaxEntries/NumShards, 1)
	}
	s := &Sharded{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	for i := range s.shards {
		s.shards[i] = New(shardOpts)
	}
	go s.sweeper(opts.SweepInterval)
	return s
}

// Set stores value under key; ttl <= 0 falls back to the default TTL.
func (s *Sharded) Set(key string, value []byte, ttl time.Duration) {
	s.shard(key).Set(key, value, ttl)
}

// Get returns the value for key and whether it was present and fresh.
func (s *Sharded) Get(key string) ([]byte, bool) {
	return s.shard(key).Get(key)
}

// Delete removes key and reports whether it existed.
func (s *Sharded) Delete(key string) bool {
	return s.shard(key).Delete(key)
}

// Sweep removes expired entries from every shard and returns the total dropped.
func (s *Sharded) Sweep() int {
	total := 0
	for _, sh := range s.shards {
		total += sh.Sweep()
	}
	return total
}

// Len returns the total number of stored entries.
func (s *Sharded) Len() int {
	total := 0
	for _, sh := range s.shards {
		total += sh.Len()
	}
	return total
}

// Bytes returns the total byte size of all keys and values.
func (s *Sharded) Bytes() int64 {
	var total int64
	for _, sh := range s.shards {
		total += sh.Bytes()
	}
	return total
}

// Stats returns counters aggregated over all shards.
func (s *Sharded) Stats() Stats {
	var agg Stats
	for _, sh := range s.shards {
		st := sh.Stats()
		agg.Hits += st.Hits
		agg.Misses += st.Misses
		agg.Evictions += st.Evictions
		agg.Expirations += st.Expirations
		agg.Entries += st.Entries
		agg.Bytes += st.Bytes
	}
	return agg
}

// Close stops the background sweeper.
func (s *Sharded) Close() {
	s.stopOnce.Do(func() { close(s.stop) })
	<-s.done
}

func (s *Sharded) shard(key string) *Cache {
	return s.shards[maphash.String(seed, key)&(NumShards-1)]
}

func (s *Sharded) sweeper(interval time.Duration) {
	defer close(s.done)
	if interval <= 0 {
		interval = time.Minute
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			s.Sweep()
		case <-s.stop:
			return
		}
	}
}
