// Package client is a ring-aware Go client for a hoard cluster.
package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/antonborisov571/hoard/api/hoardpb"
	"github.com/antonborisov571/hoard/cluster"
)

// ErrNotFound is returned by Get when the key is absent from the cluster.
var ErrNotFound = errors.New("hoard: key not found")

// DefaultTimeout bounds a single RPC when Options.Timeout is zero.
const DefaultTimeout = 3 * time.Second

// Loader produces a value for a key on a cache miss.
type Loader func(ctx context.Context, key string) ([]byte, error)

// Options configures a Client.
type Options struct {
	Nodes        []string
	VirtualNodes int
	PoolSize     int
	Timeout      time.Duration
	Dialer       cluster.DialFunc
}

// Client routes requests to primary and replica nodes of a hoard cluster.
type Client struct {
	ring    *cluster.Ring
	pools   map[string]*pool
	timeout time.Duration
	sf      singleflight.Group
}

// New builds a Client for a static set of nodes.
func New(opts Options) (*Client, error) {
	if len(opts.Nodes) == 0 {
		return nil, errors.New("hoard: at least one node is required")
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = 2
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	c := &Client{
		ring:    cluster.NewRing(opts.VirtualNodes, opts.Nodes...),
		pools:   make(map[string]*pool, len(opts.Nodes)),
		timeout: opts.Timeout,
	}
	for _, node := range opts.Nodes {
		p, err := newPool(node, opts.PoolSize, opts.Dialer)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("hoard: connect %s: %w", node, err)
		}
		c.pools[node] = p
	}
	return c, nil
}

// Get reads key from its primary node, falling back to the replica on error.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	primary, replica := c.ring.PrimaryReplica(key)
	value, err := c.getFrom(ctx, primary, key)
	if err != nil && !errors.Is(err, ErrNotFound) && replica != "" {
		value, err = c.getFrom(ctx, replica, key)
	}
	return value, err
}

// Set writes key to its primary node; ttl <= 0 uses the node default.
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	stub, err := c.stub(c.ring.Primary(key))
	if err != nil {
		return err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err = stub.Set(ctx, &hoardpb.SetRequest{
		Key:   key,
		Value: value,
		TtlMs: ttl.Milliseconds(),
	})
	return err
}

// Delete removes key from its primary node.
func (c *Client) Delete(ctx context.Context, key string) error {
	stub, err := c.stub(c.ring.Primary(key))
	if err != nil {
		return err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err = stub.Delete(ctx, &hoardpb.DeleteRequest{Key: key})
	return err
}

// GetOrLoad returns the cached value or runs loader once per key across callers.
func (c *Client) GetOrLoad(ctx context.Context, key string, ttl time.Duration, loader Loader) ([]byte, error) {
	value, err := c.Get(ctx, key)
	if err == nil {
		return value, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	v, err, _ := c.sf.Do(key, func() (any, error) {
		loaded, err := loader(ctx, key)
		if err != nil {
			return nil, err
		}
		if err := c.Set(ctx, key, loaded, ttl); err != nil {
			return nil, err
		}
		return loaded, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

// Stats collects per-node statistics from every cluster member.
func (c *Client) Stats(ctx context.Context) ([]*hoardpb.StatsResponse, error) {
	out := make([]*hoardpb.StatsResponse, 0, len(c.pools))
	for _, node := range c.ring.Nodes() {
		stub, err := c.stub(node)
		if err != nil {
			return nil, err
		}
		reqCtx, cancel := c.withTimeout(ctx)
		resp, err := stub.Stats(reqCtx, &hoardpb.StatsRequest{})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("hoard: stats from %s: %w", node, err)
		}
		out = append(out, resp)
	}
	return out, nil
}

// Close releases all node connections.
func (c *Client) Close() error {
	var firstErr error
	for _, p := range c.pools {
		if err := p.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *Client) getFrom(ctx context.Context, node, key string) ([]byte, error) {
	stub, err := c.stub(node)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := stub.Get(reqCtx, &hoardpb.GetRequest{Key: key})
	if err != nil {
		return nil, err
	}
	if !resp.GetFound() {
		return nil, ErrNotFound
	}
	return resp.GetValue(), nil
}

func (c *Client) stub(node string) (hoardpb.HoardClient, error) {
	p, ok := c.pools[node]
	if !ok {
		return nil, fmt.Errorf("hoard: no connection pool for node %q", node)
	}
	return p.get(), nil
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}
