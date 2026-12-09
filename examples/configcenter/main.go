// Command configcenter demonstrates a real client of the KV service: it reads
// a configuration key, follows leader redirects, retries on failure and prints
// changes, so the console's hot-reload story can be shown end to end.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type client struct {
	base     string
	clientID string
	request  uint64
	http     *http.Client
}

func newClient(base string) *client {
	return &client{
		base:     strings.TrimRight(base, "/"),
		clientID: randomClientID(),
		http:     &http.Client{Timeout: 3 * time.Second},
	}
}

func (c *client) get(key string) (value string, found bool, err error) {
	c.request++
	requestID := strconv.FormatUint(c.request, 10)
	path := "/kv/" + escapeKey(key)
	base := c.base

	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest(http.MethodGet, base+path, nil)
		if err != nil {
			return "", false, err
		}
		req.Header.Set("X-Client-ID", c.clientID)
		req.Header.Set("X-Request-ID", requestID)

		resp, err := c.http.Do(req)
		if err != nil {
			return "", false, err
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return "", false, readErr
		}

		switch resp.StatusCode {
		case http.StatusNotFound:
			return "", false, nil
		case http.StatusServiceUnavailable:
			var redirect struct {
				LeaderAddr string `json:"leaderAddr"`
			}
			if json.Unmarshal(body, &redirect) == nil && redirect.LeaderAddr != "" {
				base = withScheme(redirect.LeaderAddr)
				continue
			}
			return "", false, fmt.Errorf("no leader: %s", strings.TrimSpace(string(body)))
		case http.StatusOK:
			var reply struct {
				Value string `json:"value"`
			}
			if err := json.Unmarshal(body, &reply); err != nil {
				return "", false, err
			}
			return reply.Value, true, nil
		default:
			return "", false, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
	}
	return "", false, fmt.Errorf("retries exhausted")
}

func withScheme(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}

// escapeKey keeps "/" as a path separator while escaping other characters, so
// keys such as "config/demo" work with the wildcard route.
func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}

func randomClientID() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("config-%d", time.Now().UnixNano())
	}
	return "config-" + hex.EncodeToString(buf[:])
}

func main() {
	addr := flag.String("addr", "http://localhost:8001", "seed node HTTP address")
	key := flag.String("key", "config/demo", "configuration key to watch")
	interval := flag.Duration("interval", 2*time.Second, "polling interval")
	once := flag.Bool("once", false, "read once and exit")
	flag.Parse()

	c := newClient(*addr)
	last := ""
	first := true

	for {
		value, found, err := c.get(*key)
		switch {
		case err != nil:
			log.Printf("read %s: %v", *key, err)
			if *once {
				os.Exit(1)
			}
		case !found:
			log.Printf("%s 尚未配置", *key)
		case first || value != last:
			log.Printf("%s = %q", *key, value)
			last = value
			first = false
		}

		if *once {
			return
		}
		time.Sleep(*interval)
	}
}
