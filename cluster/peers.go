package cluster

import (
	"context"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/antonborisov571/hoard/api/hoardpb"
)

// DialFunc establishes a raw connection to a peer address.
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

type peerPool struct {
	mu     sync.Mutex
	dialer DialFunc
	conns  map[string]*grpc.ClientConn
}

func newPeerPool(dialer DialFunc) *peerPool {
	return &peerPool{
		dialer: dialer,
		conns:  make(map[string]*grpc.ClientConn),
	}
}

func (p *peerPool) client(addr string) (hoardpb.HoardClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn, ok := p.conns[addr]; ok {
		return hoardpb.NewHoardClient(conn), nil
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if p.dialer != nil {
		opts = append(opts, grpc.WithContextDialer(p.dialer))
	}
	conn, err := grpc.NewClient("passthrough:///"+addr, opts...)
	if err != nil {
		return nil, err
	}
	p.conns[addr] = conn
	return hoardpb.NewHoardClient(conn), nil
}

func (p *peerPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, conn := range p.conns {
		conn.Close()
		delete(p.conns, addr)
	}
}
