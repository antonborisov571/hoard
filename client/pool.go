package client

import (
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/antonborisov571/hoard/api/hoardpb"
	"github.com/antonborisov571/hoard/cluster"
)

type pool struct {
	conns []*grpc.ClientConn
	next  atomic.Uint64
}

func newPool(addr string, size int, dialer cluster.DialFunc) (*pool, error) {
	p := &pool{conns: make([]*grpc.ClientConn, 0, size)}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if dialer != nil {
		opts = append(opts, grpc.WithContextDialer(dialer))
	}
	for range size {
		conn, err := grpc.NewClient("passthrough:///"+addr, opts...)
		if err != nil {
			p.close()
			return nil, err
		}
		p.conns = append(p.conns, conn)
	}
	return p, nil
}

func (p *pool) get() hoardpb.HoardClient {
	i := p.next.Add(1) % uint64(len(p.conns))
	return hoardpb.NewHoardClient(p.conns[i])
}

func (p *pool) close() error {
	var firstErr error
	for _, conn := range p.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
