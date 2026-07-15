// Package cluster implements the distributed side of hoard: a consistent
// hash ring, node configuration, a gRPC node server and async replication.
package cluster

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// DefaultVirtualNodes is the ring position count per physical node.
const DefaultVirtualNodes = 128

// Ring is a consistent hash ring with virtual nodes.
type Ring struct {
	vnodes int
	points []uint64
	owner  map[uint64]string
	nodes  []string
}

// NewRing builds a ring with the given nodes; vnodes <= 0 uses the default.
func NewRing(vnodes int, nodes ...string) *Ring {
	if vnodes <= 0 {
		vnodes = DefaultVirtualNodes
	}
	r := &Ring{
		vnodes: vnodes,
		owner:  make(map[uint64]string),
	}
	r.Add(nodes...)
	return r
}

// Add inserts nodes into the ring, skipping ones already present.
func (r *Ring) Add(nodes ...string) {
	for _, node := range nodes {
		if r.contains(node) {
			continue
		}
		r.nodes = append(r.nodes, node)
		for i := range r.vnodes {
			h := hashKey(node + "#" + strconv.Itoa(i))
			if _, taken := r.owner[h]; taken {
				continue
			}
			r.owner[h] = node
			r.points = append(r.points, h)
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
}

// Nodes returns the physical nodes in insertion order.
func (r *Ring) Nodes() []string {
	out := make([]string, len(r.nodes))
	copy(out, r.nodes)
	return out
}

// Primary returns the node owning key, or "" for an empty ring.
func (r *Ring) Primary(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	return r.owner[r.points[r.search(key)]]
}

// PrimaryReplica returns the owner of key and the next distinct node on the ring.
func (r *Ring) PrimaryReplica(key string) (string, string) {
	if len(r.points) == 0 {
		return "", ""
	}
	start := r.search(key)
	primary := r.owner[r.points[start]]
	if len(r.nodes) < 2 {
		return primary, ""
	}
	for i := 1; i < len(r.points); i++ {
		node := r.owner[r.points[(start+i)%len(r.points)]]
		if node != primary {
			return primary, node
		}
	}
	return primary, ""
}

func (r *Ring) search(key string) int {
	h := hashKey(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })
	if i == len(r.points) {
		return 0
	}
	return i
}

func (r *Ring) contains(node string) bool {
	for _, n := range r.nodes {
		if n == node {
			return true
		}
	}
	return false
}

func hashKey(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return mix(h.Sum64())
}

func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
