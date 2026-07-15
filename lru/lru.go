// Package lru provides an in-memory LRU cache with per-entry TTL,
// capacity limits by bytes and entry count, and 256-way sharding.
package lru

import (
	"container/list"
	"sync"
	"time"
)

// EvictionReason explains why an entry left the cache.
type EvictionReason int

// Eviction reasons reported to the OnEvict callback.
const (
	ReasonCapacity EvictionReason = iota
	ReasonExpired
	ReasonDeleted
	ReasonReplaced
)

// EvictFunc is called with the shard lock held and must not touch the cache.
type EvictFunc func(key string, value []byte, reason EvictionReason)

// Options configures a Cache or a Sharded cache.
type Options struct {
	MaxBytes      int64
	MaxEntries    int
	DefaultTTL    time.Duration
	SweepInterval time.Duration
	OnEvict       EvictFunc
}

// Stats holds cumulative cache counters and current size.
type Stats struct {
	Hits        uint64
	Misses      uint64
	Evictions   uint64
	Expirations uint64
	Entries     int
	Bytes       int64
}

type entry struct {
	key       string
	value     []byte
	expiresAt int64
}

func (e *entry) size() int64 {
	return int64(len(e.key) + len(e.value))
}

func (e *entry) expired(now int64) bool {
	return e.expiresAt != 0 && now >= e.expiresAt
}

// Cache is a single-lock LRU cache safe for concurrent use.
type Cache struct {
	mu         sync.Mutex
	maxBytes   int64
	maxEntries int
	defaultTTL time.Duration
	onEvict    EvictFunc
	ll         *list.List
	items      map[string]*list.Element
	bytes      int64
	stats      Stats
}

// New returns an empty Cache; zero MaxBytes or MaxEntries means unlimited.
func New(opts Options) *Cache {
	return &Cache{
		maxBytes:   opts.MaxBytes,
		maxEntries: opts.MaxEntries,
		defaultTTL: opts.DefaultTTL,
		onEvict:    opts.OnEvict,
		ll:         list.New(),
		items:      make(map[string]*list.Element),
	}
}

// Set stores value under key; ttl <= 0 falls back to the default TTL.
func (c *Cache) Set(key string, value []byte, ttl time.Duration) {
	if ttl <= 0 {
		ttl = c.defaultTTL
	}
	var expiresAt int64
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl).UnixNano()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		old := el.Value.(*entry)
		c.bytes += int64(len(value)) - int64(len(old.value))
		oldValue := old.value
		old.value = value
		old.expiresAt = expiresAt
		c.ll.MoveToFront(el)
		c.notify(key, oldValue, ReasonReplaced)
		c.evictOverflow()
		return
	}
	e := &entry{key: key, value: value, expiresAt: expiresAt}
	c.items[key] = c.ll.PushFront(e)
	c.bytes += e.size()
	c.evictOverflow()
}

// Get returns the value for key and whether it was present and fresh.
func (c *Cache) Get(key string) ([]byte, bool) {
	now := time.Now().UnixNano()
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		c.stats.Misses++
		return nil, false
	}
	e := el.Value.(*entry)
	if e.expired(now) {
		c.removeElement(el, ReasonExpired)
		c.stats.Expirations++
		c.stats.Misses++
		return nil, false
	}
	c.ll.MoveToFront(el)
	c.stats.Hits++
	return e.value, true
}

// Delete removes key and reports whether it existed.
func (c *Cache) Delete(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return false
	}
	c.removeElement(el, ReasonDeleted)
	return true
}

// Sweep removes all expired entries and returns how many were dropped.
func (c *Cache) Sweep() int {
	now := time.Now().UnixNano()
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := 0
	for el := c.ll.Back(); el != nil; {
		prev := el.Prev()
		if el.Value.(*entry).expired(now) {
			c.removeElement(el, ReasonExpired)
			c.stats.Expirations++
			removed++
		}
		el = prev
	}
	return removed
}

// Len returns the number of stored entries, including not yet swept ones.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// Bytes returns the current byte size of all keys and values.
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// Stats returns a snapshot of cache counters.
func (c *Cache) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Entries = c.ll.Len()
	s.Bytes = c.bytes
	return s
}

func (c *Cache) evictOverflow() {
	for (c.maxEntries > 0 && c.ll.Len() > c.maxEntries) ||
		(c.maxBytes > 0 && c.bytes > c.maxBytes) {
		el := c.ll.Back()
		if el == nil {
			return
		}
		c.removeElement(el, ReasonCapacity)
		c.stats.Evictions++
	}
}

func (c *Cache) removeElement(el *list.Element, reason EvictionReason) {
	e := el.Value.(*entry)
	c.ll.Remove(el)
	delete(c.items, e.key)
	c.bytes -= e.size()
	c.notify(e.key, e.value, reason)
}

func (c *Cache) notify(key string, value []byte, reason EvictionReason) {
	if c.onEvict != nil {
		c.onEvict(key, value, reason)
	}
}
