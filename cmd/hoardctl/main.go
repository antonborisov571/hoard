// Command hoardctl is a small CLI for talking to a hoard cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/antonborisov571/hoard/client"
)

const usage = `usage: hoardctl -nodes host:port[,host:port...] <command>

commands:
  get <key>
  set <key> <value> [ttl]
  del <key>
  stats
`

func main() {
	nodes := flag.String("nodes", "127.0.0.1:4700", "comma-separated node addresses")
	timeout := flag.Duration("timeout", 3*time.Second, "per-request timeout")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	c, err := client.New(client.Options{
		Nodes:   strings.Split(*nodes, ","),
		Timeout: *timeout,
	})
	if err != nil {
		fail(err)
	}
	defer c.Close()

	if err := run(c, args); err != nil {
		fail(err)
	}
}

func run(c *client.Client, args []string) error {
	ctx := context.Background()
	switch cmd, rest := args[0], args[1:]; cmd {
	case "get":
		if len(rest) != 1 {
			return errors.New("get expects exactly one key")
		}
		value, err := c.Get(ctx, rest[0])
		if err != nil {
			return err
		}
		fmt.Println(string(value))
		return nil
	case "set":
		if len(rest) < 2 || len(rest) > 3 {
			return errors.New("set expects a key, a value and an optional ttl")
		}
		var ttl time.Duration
		if len(rest) == 3 {
			d, err := time.ParseDuration(rest[2])
			if err != nil {
				return fmt.Errorf("bad ttl: %w", err)
			}
			ttl = d
		}
		return c.Set(ctx, rest[0], []byte(rest[1]), ttl)
	case "del":
		if len(rest) != 1 {
			return errors.New("del expects exactly one key")
		}
		return c.Delete(ctx, rest[0])
	case "stats":
		stats, err := c.Stats(ctx)
		if err != nil {
			return err
		}
		for _, s := range stats {
			fmt.Printf("%s\tentries=%d bytes=%d hits=%d misses=%d evictions=%d expirations=%d repl_dropped=%d repl_errors=%d\n",
				s.GetNode(), s.GetEntries(), s.GetBytes(), s.GetHits(), s.GetMisses(),
				s.GetEvictions(), s.GetExpirations(), s.GetReplicationDropped(), s.GetReplicationErrors())
		}
		return nil
	default:
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "hoardctl: %v\n", err)
	os.Exit(1)
}
