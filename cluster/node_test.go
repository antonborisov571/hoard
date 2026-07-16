package cluster

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/antonborisov571/hoard/api/hoardpb"
)

type testCluster struct {
	nodes     map[string]*Node
	listeners map[string]*bufconn.Listener
}

func startTestCluster(t *testing.T, addrs ...string) *testCluster {
	t.Helper()
	tc := &testCluster{
		nodes:     make(map[string]*Node),
		listeners: make(map[string]*bufconn.Listener),
	}
	for _, addr := range addrs {
		tc.listeners[addr] = bufconn.Listen(1 << 20)
	}
	dialer := func(_ context.Context, addr string) (net.Conn, error) {
		lis, ok := tc.listeners[addr]
		if !ok {
			return nil, fmt.Errorf("unknown test address %s", addr)
		}
		return lis.Dial()
	}
	for _, addr := range addrs {
		cfg := &Config{Listen: addr, Advertise: addr, Nodes: addrs}
		node, err := NewNode(cfg, WithDialer(dialer))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", addr, err)
		}
		tc.nodes[addr] = node
		go node.Serve(tc.listeners[addr])
	}
	t.Cleanup(func() {
		for _, n := range tc.nodes {
			n.Shutdown()
		}
	})
	return tc
}

func (tc *testCluster) client(t *testing.T, addr string) hoardpb.HoardClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(_ context.Context, a string) (net.Conn, error) {
			return tc.listeners[a].Dial()
		}),
	)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return hoardpb.NewHoardClient(conn)
}

func keyOwnedBy(t *testing.T, ring *Ring, primary, replica string) string {
	t.Helper()
	for i := range 100000 {
		key := fmt.Sprintf("probe-%d", i)
		p, r := ring.PrimaryReplica(key)
		if p == primary && r == replica {
			return key
		}
	}
	t.Fatalf("no key found with primary %s and replica %s", primary, replica)
	return ""
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestReplicationSetReachesReplica(t *testing.T) {
	addrs := []string{"node-a", "node-b"}
	tc := startTestCluster(t, addrs...)
	ring := NewRing(0, addrs...)
	key := keyOwnedBy(t, ring, "node-a", "node-b")
	ctx := context.Background()

	primary := tc.client(t, "node-a")
	if _, err := primary.Set(ctx, &hoardpb.SetRequest{Key: key, Value: []byte("hello")}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	replica := tc.client(t, "node-b")
	waitFor(t, "replica to receive the entry", func() bool {
		resp, err := replica.Get(ctx, &hoardpb.GetRequest{Key: key})
		return err == nil && resp.GetFound() && string(resp.GetValue()) == "hello"
	})
}

func TestReplicationDeleteReachesReplica(t *testing.T) {
	addrs := []string{"node-a", "node-b"}
	tc := startTestCluster(t, addrs...)
	ring := NewRing(0, addrs...)
	key := keyOwnedBy(t, ring, "node-a", "node-b")
	ctx := context.Background()

	primary := tc.client(t, "node-a")
	replica := tc.client(t, "node-b")
	if _, err := primary.Set(ctx, &hoardpb.SetRequest{Key: key, Value: []byte("hello")}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	waitFor(t, "replica to receive the entry", func() bool {
		resp, err := replica.Get(ctx, &hoardpb.GetRequest{Key: key})
		return err == nil && resp.GetFound()
	})
	if _, err := primary.Delete(ctx, &hoardpb.DeleteRequest{Key: key}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	waitFor(t, "replica to drop the entry", func() bool {
		resp, err := replica.Get(ctx, &hoardpb.GetRequest{Key: key})
		return err == nil && !resp.GetFound()
	})
}

func TestReplicateDoesNotEcho(t *testing.T) {
	addrs := []string{"node-a", "node-b"}
	tc := startTestCluster(t, addrs...)
	ctx := context.Background()

	b := tc.client(t, "node-b")
	if _, err := b.Replicate(ctx, &hoardpb.ReplicateRequest{
		Op: hoardpb.Op_OP_SET, Key: "any", Value: []byte("v"),
	}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	resp, err := b.Get(ctx, &hoardpb.GetRequest{Key: "any"})
	if err != nil || !resp.GetFound() {
		t.Fatalf("Get after Replicate: found=%v err=%v", resp.GetFound(), err)
	}
	if got, _ := tc.nodes["node-a"].cache.Get("any"); got != nil {
		t.Error("Replicate echoed the entry back to another node")
	}
}

func TestStatsRPC(t *testing.T) {
	addrs := []string{"node-a", "node-b"}
	tc := startTestCluster(t, addrs...)
	ctx := context.Background()
	a := tc.client(t, "node-a")
	if _, err := a.Set(ctx, &hoardpb.SetRequest{Key: "k", Value: []byte("v")}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := a.Get(ctx, &hoardpb.GetRequest{Key: "k"}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	resp, err := a.Stats(ctx, &hoardpb.StatsRequest{})
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if resp.GetNode() != "node-a" {
		t.Errorf("Stats node = %s, want node-a", resp.GetNode())
	}
	if resp.GetEntries() != 1 {
		t.Errorf("Stats entries = %d, want 1", resp.GetEntries())
	}
}
