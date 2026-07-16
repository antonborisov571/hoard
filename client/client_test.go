package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/antonborisov571/hoard/api/hoardpb"
	"github.com/antonborisov571/hoard/cluster"
)

type fakeCluster struct {
	addrs     []string
	nodes     map[string]*cluster.Node
	listeners map[string]*bufconn.Listener
	mu        sync.Mutex
	killed    map[string]bool
}

func startFakeCluster(t *testing.T, addrs ...string) *fakeCluster {
	t.Helper()
	fc := &fakeCluster{
		addrs:     addrs,
		nodes:     make(map[string]*cluster.Node),
		listeners: make(map[string]*bufconn.Listener),
		killed:    make(map[string]bool),
	}
	for _, addr := range addrs {
		fc.listeners[addr] = bufconn.Listen(1 << 20)
	}
	for _, addr := range addrs {
		cfg := &cluster.Config{Listen: addr, Advertise: addr, Nodes: addrs}
		node, err := cluster.NewNode(cfg, cluster.WithDialer(fc.dial))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", addr, err)
		}
		fc.nodes[addr] = node
		go node.Serve(fc.listeners[addr])
	}
	t.Cleanup(func() {
		for addr, n := range fc.nodes {
			if !fc.isKilled(addr) {
				n.Shutdown()
			}
		}
	})
	return fc
}

func (fc *fakeCluster) dial(_ context.Context, addr string) (net.Conn, error) {
	if fc.isKilled(addr) {
		return nil, fmt.Errorf("node %s is down", addr)
	}
	lis, ok := fc.listeners[addr]
	if !ok {
		return nil, fmt.Errorf("unknown test address %s", addr)
	}
	return lis.Dial()
}

func (fc *fakeCluster) kill(addr string) {
	fc.mu.Lock()
	fc.killed[addr] = true
	fc.mu.Unlock()
	fc.nodes[addr].Shutdown()
	fc.listeners[addr].Close()
}

func (fc *fakeCluster) isKilled(addr string) bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.killed[addr]
}

func (fc *fakeCluster) rawStub(t *testing.T, addr string) hoardpb.HoardClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(fc.dial),
	)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return hoardpb.NewHoardClient(conn)
}

func (fc *fakeCluster) newClient(t *testing.T) *Client {
	t.Helper()
	c, err := New(Options{
		Nodes:   fc.addrs,
		Dialer:  fc.dial,
		Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func keyWithPrimary(t *testing.T, ring *cluster.Ring, primary string) string {
	t.Helper()
	for i := range 100000 {
		key := fmt.Sprintf("probe-%d", i)
		if ring.Primary(key) == primary {
			return key
		}
	}
	t.Fatalf("no key found with primary %s", primary)
	return ""
}

func waitReplicated(t *testing.T, stub hoardpb.HoardClient, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := stub.Get(context.Background(), &hoardpb.GetRequest{Key: key})
		if err == nil && resp.GetFound() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for replication")
}

func TestClientSetGetDelete(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	ctx := context.Background()

	if err := c.Set(ctx, "greeting", []byte("hello"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, err := c.Get(ctx, "greeting")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("Get = %q, want %q", got, "hello")
	}
	if err := c.Delete(ctx, "greeting"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Get(ctx, "greeting"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after Delete: err = %v, want ErrNotFound", err)
	}
}

func TestClientFailoverToReplica(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	ctx := context.Background()
	ring := cluster.NewRing(0, fc.addrs...)
	key := keyWithPrimary(t, ring, "node-a")
	_, replica := ring.PrimaryReplica(key)

	if err := c.Set(ctx, key, []byte("survives"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	waitReplicated(t, fc.rawStub(t, replica), key)

	fc.kill("node-a")

	got, err := c.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get after primary kill: %v", err)
	}
	if string(got) != "survives" {
		t.Errorf("Get after primary kill = %q, want %q", got, "survives")
	}
}

func TestClientMissIsNotFailover(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	if _, err := c.Get(context.Background(), "absent"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get missing key: err = %v, want ErrNotFound", err)
	}
}

func TestGetOrLoadSingleflight(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	ctx := context.Background()

	var calls atomic.Int64
	release := make(chan struct{})
	loader := func(context.Context, string) ([]byte, error) {
		calls.Add(1)
		<-release
		return []byte("loaded"), nil
	}

	const workers = 16
	results := make([][]byte, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = c.GetOrLoad(ctx, "dogpile", 0, loader)
		}()
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if string(results[i]) != "loaded" {
			t.Errorf("worker %d got %q, want %q", i, results[i], "loaded")
		}
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("loader calls = %d, want 1", got)
	}
	got, err := c.Get(ctx, "dogpile")
	if err != nil || string(got) != "loaded" {
		t.Errorf("Get after load = %q, %v; want cached value", got, err)
	}
}

func TestGetOrLoadSkipsLoaderOnHit(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	ctx := context.Background()
	if err := c.Set(ctx, "warm", []byte("cached"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, err := c.GetOrLoad(ctx, "warm", 0, func(context.Context, string) ([]byte, error) {
		t.Error("loader called on cache hit")
		return nil, nil
	})
	if err != nil || string(got) != "cached" {
		t.Errorf("GetOrLoad = %q, %v; want cached hit", got, err)
	}
}

func TestClientStats(t *testing.T) {
	fc := startFakeCluster(t, "node-a", "node-b")
	c := fc.newClient(t)
	ctx := context.Background()
	if err := c.Set(ctx, "k", []byte("v"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	stats, err := c.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if len(stats) != 2 {
		t.Fatalf("Stats returned %d nodes, want 2", len(stats))
	}
	var total int64
	for _, s := range stats {
		total += s.GetEntries()
	}
	if total < 1 {
		t.Errorf("total entries = %d, want >= 1", total)
	}
}
