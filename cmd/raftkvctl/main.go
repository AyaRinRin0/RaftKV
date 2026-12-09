// Command raftkvctl is a small CLI for RaftKV. It follows leader redirects and
// retries other seeds, so it can be pointed at any node.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"raftkv/client"
)

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8001", "comma-separated seed HTTP addresses")
	clientID := flag.String("client-id", "", "optional client ID for retry dedup")
	timeout := flag.Duration("timeout", 5*time.Second, "request timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	c := client.New(strings.Split(*addr, ","))
	if *clientID != "" {
		c.SetClientID(*clientID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch args[0] {
	case "put":
		if len(args) != 3 {
			usage()
			os.Exit(2)
		}
		result, err := c.Put(ctx, args[1], args[2])
		exitOn(err)
		fmt.Printf("ok index=%d\n", result.Index)
	case "get":
		if len(args) != 2 {
			usage()
			os.Exit(2)
		}
		result, err := c.Get(ctx, args[1])
		exitOn(err)
		if !result.Found {
			fmt.Fprintln(os.Stderr, "not found")
			os.Exit(1)
		}
		fmt.Println(result.Value)
	case "del", "delete":
		if len(args) != 2 {
			usage()
			os.Exit(2)
		}
		result, err := c.Delete(ctx, args[1])
		exitOn(err)
		fmt.Printf("ok index=%d\n", result.Index)
	case "list", "ls":
		if len(args) > 2 {
			usage()
			os.Exit(2)
		}
		prefix := ""
		if len(args) == 2 {
			prefix = args[1]
		}
		keys, err := c.List(ctx, prefix)
		exitOn(err)
		for _, key := range keys {
			fmt.Println(key)
		}
	case "status":
		status, err := c.Status(ctx)
		exitOn(err)
		data, err := json.MarshalIndent(status, "", "  ")
		exitOn(err)
		fmt.Println(string(data))
	default:
		usage()
		os.Exit(2)
	}
}

func exitOn(err error) {
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

func usage() {
	fmt.Fprint(os.Stderr, `raftkvctl - RaftKV command line client

usage:
  raftkvctl [-addr seeds] put <key> <value>
  raftkvctl [-addr seeds] get <key>
  raftkvctl [-addr seeds] del <key>
  raftkvctl [-addr seeds] list [prefix]
  raftkvctl [-addr seeds] status

flags:
  -addr       comma-separated seeds (default http://127.0.0.1:8001)
  -client-id  optional client ID for retry dedup
  -timeout    request timeout (default 5s)
`)
}
