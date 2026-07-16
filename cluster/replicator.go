package cluster

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/antonborisov571/hoard/api/hoardpb"
)

const replicateTimeout = 2 * time.Second

type repTask struct {
	target string
	req    *hoardpb.ReplicateRequest
}

type replicator struct {
	queue   chan repTask
	peers   *peerPool
	done    chan struct{}
	dropped atomic.Uint64
	errors  atomic.Uint64
}

func newReplicator(peers *peerPool, queueSize int) *replicator {
	r := &replicator{
		queue: make(chan repTask, queueSize),
		peers: peers,
		done:  make(chan struct{}),
	}
	go r.run()
	return r
}

func (r *replicator) enqueue(t repTask) {
	for {
		select {
		case r.queue <- t:
			return
		default:
		}
		select {
		case <-r.queue:
			r.dropped.Add(1)
		default:
		}
	}
}

func (r *replicator) run() {
	defer close(r.done)
	for t := range r.queue {
		r.deliver(t)
	}
}

func (r *replicator) deliver(t repTask) {
	client, err := r.peers.client(t.target)
	if err != nil {
		r.errors.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), replicateTimeout)
	defer cancel()
	if _, err := client.Replicate(ctx, t.req); err != nil {
		r.errors.Add(1)
	}
}

func (r *replicator) close() {
	close(r.queue)
	<-r.done
}
