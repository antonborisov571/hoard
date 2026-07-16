package cluster

import (
	"context"
	"net"
	"time"

	"google.golang.org/grpc"

	"github.com/antonborisov571/hoard/api/hoardpb"
	"github.com/antonborisov571/hoard/lru"
)

// Node is a hoard cluster member serving the Hoard gRPC service.
type Node struct {
	hoardpb.UnimplementedHoardServer
	cfg    *Config
	cache  *lru.Sharded
	ring   *Ring
	peers  *peerPool
	repl   *replicator
	server *grpc.Server
}

// NodeOption customizes Node construction.
type NodeOption func(*nodeOptions)

type nodeOptions struct {
	dialer DialFunc
}

// WithDialer overrides how the node connects to its peers.
func WithDialer(d DialFunc) NodeOption {
	return func(o *nodeOptions) { o.dialer = d }
}

// NewNode builds a node from cfg with its own cache, ring and replicator.
func NewNode(cfg *Config, opts ...NodeOption) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var o nodeOptions
	for _, opt := range opts {
		opt(&o)
	}
	peers := newPeerPool(o.dialer)
	n := &Node{
		cfg: cfg,
		cache: lru.NewSharded(lru.Options{
			MaxBytes:      cfg.MaxBytes,
			MaxEntries:    cfg.MaxEntries,
			DefaultTTL:    cfg.DefaultTTL,
			SweepInterval: cfg.SweepInterval,
		}),
		ring:   NewRing(cfg.VirtualNodes, cfg.Nodes...),
		peers:  peers,
		repl:   newReplicator(peers, cfg.ReplicationQueue),
		server: grpc.NewServer(),
	}
	hoardpb.RegisterHoardServer(n.server, n)
	return n, nil
}

// Serve accepts gRPC connections on lis until Shutdown is called.
func (n *Node) Serve(lis net.Listener) error {
	return n.server.Serve(lis)
}

// Shutdown gracefully stops the server, the replicator and the cache.
func (n *Node) Shutdown() {
	n.server.GracefulStop()
	n.repl.close()
	n.peers.close()
	n.cache.Close()
}

// Get serves a read from the local cache.
func (n *Node) Get(_ context.Context, req *hoardpb.GetRequest) (*hoardpb.GetResponse, error) {
	value, found := n.cache.Get(req.GetKey())
	return &hoardpb.GetResponse{Value: value, Found: found}, nil
}

// Set stores the entry locally and asynchronously replicates it.
func (n *Node) Set(_ context.Context, req *hoardpb.SetRequest) (*hoardpb.SetResponse, error) {
	n.cache.Set(req.GetKey(), req.GetValue(), time.Duration(req.GetTtlMs())*time.Millisecond)
	n.replicate(&hoardpb.ReplicateRequest{
		Op:    hoardpb.Op_OP_SET,
		Key:   req.GetKey(),
		Value: req.GetValue(),
		TtlMs: req.GetTtlMs(),
	})
	return &hoardpb.SetResponse{}, nil
}

// Delete removes the entry locally and asynchronously replicates the delete.
func (n *Node) Delete(_ context.Context, req *hoardpb.DeleteRequest) (*hoardpb.DeleteResponse, error) {
	existed := n.cache.Delete(req.GetKey())
	n.replicate(&hoardpb.ReplicateRequest{
		Op:  hoardpb.Op_OP_DELETE,
		Key: req.GetKey(),
	})
	return &hoardpb.DeleteResponse{Existed: existed}, nil
}

// Stats reports local cache and replication counters.
func (n *Node) Stats(_ context.Context, _ *hoardpb.StatsRequest) (*hoardpb.StatsResponse, error) {
	s := n.cache.Stats()
	return &hoardpb.StatsResponse{
		Node:               n.cfg.Advertise,
		Hits:               s.Hits,
		Misses:             s.Misses,
		Evictions:          s.Evictions,
		Expirations:        s.Expirations,
		Entries:            int64(s.Entries),
		Bytes:              s.Bytes,
		ReplicationDropped: n.repl.dropped.Load(),
		ReplicationErrors:  n.repl.errors.Load(),
	}, nil
}

// Replicate applies a replicated operation locally without re-replication.
func (n *Node) Replicate(_ context.Context, req *hoardpb.ReplicateRequest) (*hoardpb.ReplicateResponse, error) {
	switch req.GetOp() {
	case hoardpb.Op_OP_SET:
		n.cache.Set(req.GetKey(), req.GetValue(), time.Duration(req.GetTtlMs())*time.Millisecond)
	case hoardpb.Op_OP_DELETE:
		n.cache.Delete(req.GetKey())
	}
	return &hoardpb.ReplicateResponse{}, nil
}

// CacheStats returns the local cache counters.
func (n *Node) CacheStats() lru.Stats {
	return n.cache.Stats()
}

// ReplicationDropped returns how many replication tasks were dropped on overflow.
func (n *Node) ReplicationDropped() uint64 {
	return n.repl.dropped.Load()
}

func (n *Node) replicate(req *hoardpb.ReplicateRequest) {
	primary, replica := n.ring.PrimaryReplica(req.GetKey())
	target := replica
	if primary != n.cfg.Advertise {
		target = primary
	}
	if target == "" || target == n.cfg.Advertise {
		return
	}
	n.repl.enqueue(repTask{target: target, req: req})
}
