// Command hoardd runs a single hoard cache node.
package main

import (
	"context"
	"expvar"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/antonborisov571/hoard/cluster"
)

func main() {
	configPath := flag.String("config", "hoard.yaml", "path to YAML config")
	flag.Parse()

	cfg, err := cluster.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("hoardd: %v", err)
	}

	node, err := cluster.NewNode(cfg)
	if err != nil {
		log.Fatalf("hoardd: %v", err)
	}

	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		log.Fatalf("hoardd: listen %s: %v", cfg.Listen, err)
	}

	metrics := startMetrics(cfg, node)

	go func() {
		log.Printf("hoardd: serving gRPC on %s as %s", cfg.Listen, cfg.Advertise)
		if err := node.Serve(lis); err != nil {
			log.Fatalf("hoardd: serve: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Print("hoardd: shutting down")

	node.Shutdown()
	if metrics != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		metrics.Shutdown(ctx)
	}
	log.Print("hoardd: bye")
}

func startMetrics(cfg *cluster.Config, node *cluster.Node) *http.Server {
	if cfg.MetricsListen == "" {
		return nil
	}
	expvar.Publish("hoard", expvar.Func(func() any {
		s := node.CacheStats()
		return map[string]any{
			"node":                cfg.Advertise,
			"hits":                s.Hits,
			"misses":              s.Misses,
			"evictions":           s.Evictions,
			"expirations":         s.Expirations,
			"entries":             s.Entries,
			"bytes":               s.Bytes,
			"replication_dropped": node.ReplicationDropped(),
		}
	}))
	srv := &http.Server{Addr: cfg.MetricsListen, Handler: http.DefaultServeMux}
	go func() {
		log.Printf("hoardd: metrics on http://%s/debug/vars", cfg.MetricsListen)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("hoardd: metrics: %v", err)
		}
	}()
	return srv
}
