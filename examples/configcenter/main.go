// Command configcenter demonstrates a real client of the KV service: it reads
// a configuration key, follows leader redirects, retries on failure and prints
// changes, so the console's hot-reload story can be shown end to end.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"raftkv/client"
)

func main() {
	addr := flag.String("addr", "http://localhost:8001", "seed node HTTP address")
	key := flag.String("key", "config/demo", "configuration key to watch")
	interval := flag.Duration("interval", 2*time.Second, "polling interval")
	once := flag.Bool("once", false, "read once and exit")
	flag.Parse()

	c := client.New([]string{*addr})
	last := ""
	first := true

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		result, err := c.Get(ctx, *key)
		cancel()

		switch {
		case err != nil:
			log.Printf("read %s: %v", *key, err)
			if *once {
				os.Exit(1)
			}
		case !result.Found:
			log.Printf("%s 尚未配置", *key)
		case first || result.Value != last:
			log.Printf("%s = %q", *key, result.Value)
			last = result.Value
			first = false
		}

		if *once {
			return
		}
		time.Sleep(*interval)
	}
}
