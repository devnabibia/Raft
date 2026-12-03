// kvctl is a command-line client for the cluster.
//
//	kvctl -addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 put name alice
//	kvctl get name
//	kvctl status
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/devnabibia/Raft/client"
)

const usage = `usage: kvctl [-addrs host:port,...] [-timeout 10s] <command>

commands:
  put <key> <value...>          store a value
  get <key> [-stale <addr>]     linearizable read (or a stale read from one node)
  del <key>                     delete a key
  incr <key> [delta]            atomic counter (default delta 1)
  cas <key> <expect|--absent> <new>   compare-and-swap
  status                        role, term and log positions of every node

Addresses default to $KV_ADDRS or 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003.`

func main() {
	def := os.Getenv("KV_ADDRS")
	if def == "" {
		def = "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"
	}
	addrs := flag.String("addrs", def, "cluster node addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall time allowed for the command")
	token := flag.String("token", os.Getenv("KV_CLIENT_TOKEN"), "client bearer token (prefer KV_CLIENT_TOKEN)")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	list := strings.Split(*addrs, ",")
	c := client.NewWithToken(*token, list...)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	die := func(err error) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	need := func(n int) {
		if len(args) < n {
			flag.Usage()
			os.Exit(2)
		}
	}

	switch args[0] {
	case "put":
		need(3)
		if err := c.Put(ctx, args[1], strings.Join(args[2:], " ")); err != nil {
			die(err)
		}
		fmt.Println("OK")
	case "get":
		need(2)
		var v string
		var err error
		if len(args) == 4 && args[2] == "-stale" {
			v, err = c.GetStale(ctx, args[3], args[1])
		} else {
			v, err = c.Get(ctx, args[1])
		}
		if errors.Is(err, client.ErrNotFound) {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		if err != nil {
			die(err)
		}
		fmt.Println(v)
	case "del":
		need(2)
		existed, err := c.Delete(ctx, args[1])
		if err != nil {
			die(err)
		}
		fmt.Println("deleted:", existed)
	case "incr":
		need(2)
		delta := int64(1)
		if len(args) > 2 {
			d, err := strconv.ParseInt(args[2], 10, 64)
			if err != nil {
				die(fmt.Errorf("delta must be an integer"))
			}
			delta = d
		}
		n, err := c.Incr(ctx, args[1], delta)
		if err != nil {
			die(err)
		}
		fmt.Println(n)
	case "cas":
		need(4)
		var expect *string
		if args[2] != "--absent" {
			expect = &args[2]
		}
		ok, err := c.CompareAndSwap(ctx, args[1], expect, args[3])
		if err != nil {
			die(err)
		}
		fmt.Println("swapped:", ok)
	case "status":
		fmt.Printf("%-22s %-4s %-10s %5s %7s %7s %8s %5s %5s\n", "ADDRESS", "ID", "ROLE", "TERM", "LEADER", "COMMIT", "APPLIED", "LOG", "SNAP")
		for _, a := range list {
			sctx, scancel := context.WithTimeout(ctx, 2*time.Second)
			st, err := c.Status(sctx, a)
			scancel()
			if err != nil {
				fmt.Printf("%-22s unreachable\n", a)
				continue
			}
			fmt.Printf("%-22s %-4d %-10s %5d %7d %7d %8d %5d %5d\n", a, st.ID, st.Role, st.Term, st.Leader, st.CommitIndex, st.Applied, st.LogEntries, st.SnapshotIndex)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}
