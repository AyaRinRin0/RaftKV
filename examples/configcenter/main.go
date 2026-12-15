// Command configcenter demonstrates a real application of the KV service: a
// small config-driven HTTP service. It watches a configuration key, serves the
// latest value over HTTP and keeps serving the last known value while the
// cluster elects a new leader.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"raftkv/client"
)

type configSnapshot struct {
	Value     string    `json:"value"`
	Found     bool      `json:"found"`
	Index     int       `json:"index"`
	CheckedAt time.Time `json:"checked_at"`
}

type serviceState struct {
	mu       sync.RWMutex
	snapshot configSnapshot
}

func (s *serviceState) set(result client.Result) {
	s.mu.Lock()
	s.snapshot = configSnapshot{
		Value:     result.Value,
		Found:     result.Found,
		Index:     result.Index,
		CheckedAt: time.Now(),
	}
	s.mu.Unlock()
}

func (s *serviceState) get() configSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}

func main() {
	addr := flag.String("addr", "http://localhost:8001,http://localhost:8002,http://localhost:8003", "comma-separated seed node HTTP addresses")
	key := flag.String("key", "config/demo", "configuration key to watch")
	interval := flag.Duration("interval", 2*time.Second, "polling interval")
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address for the demo service")
	once := flag.Bool("once", false, "read once and exit")
	flag.Parse()

	c := client.New(strings.Split(*addr, ","))

	if *once {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		result, err := c.Get(ctx, *key)
		cancel()
		if err != nil {
			log.Printf("read %s: %v", *key, err)
			os.Exit(1)
		}
		if !result.Found {
			log.Printf("%s 尚未配置", *key)
			return
		}
		log.Printf("%s = %q", *key, result.Value)
		return
	}

	state := &serviceState{}
	go watch(c, *key, *interval, state)

	server := &http.Server{
		Addr:              *listen,
		Handler:           newMux(state, *key),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("config demo service listening on http://%s, watching %s", *listen, *key)
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("http server: %v", err)
	}
}

// newMux builds the demo service's HTTP routes. It reads only the in-memory
// snapshot, so requests keep succeeding while the cluster elects a new leader.
func newMux(state *serviceState, key string) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
		snapshot := state.get()
		message := snapshot.Value
		if !snapshot.Found {
			message = fmt.Sprintf("(%s 尚未配置)", key)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"service":     "configcenter-demo",
			"key":         key,
			"message":     message,
			"found":       snapshot.Found,
			"configIndex": snapshot.Index,
			"checkedAt":   snapshot.CheckedAt,
		})
	})
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, state.get())
	})
	return mux
}

// watch polls the configuration key and updates the in-memory snapshot. When
// the cluster is unavailable it keeps the last known value, so the service
// continues to answer requests while a new leader is elected.
func watch(c *client.Client, key string, interval time.Duration, state *serviceState) {
	lastFound := false
	lastValue := ""
	first := true

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		result, err := c.Get(ctx, key)
		cancel()

		switch {
		case err != nil:
			log.Printf("read %s: %v", key, err)
		case !result.Found:
			if first || lastFound {
				log.Printf("%s 尚未配置", key)
			}
			lastFound = false
			lastValue = ""
			first = false
			state.set(client.Result{Found: false})
		default:
			if first || !lastFound || result.Value != lastValue {
				log.Printf("%s = %q", key, result.Value)
			}
			lastFound = true
			lastValue = result.Value
			first = false
			state.set(result)
		}

		time.Sleep(interval)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
