package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestClientFollowsLeaderAndReusesRequestID(t *testing.T) {
	var (
		mu        sync.Mutex
		firstID   string
		secondID  string
		gotPath   string
		gotValue  string
		leaderURL string
	)

	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		secondID = r.Header.Get("X-Request-ID")
		gotPath = r.URL.Path
		gotValue = string(body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"ok":true,"index":7}`)
	}))
	defer leader.Close()
	leaderURL = leader.URL

	follower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		firstID = r.Header.Get("X-Request-ID")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, `{"ok":false,"error":"not leader","leader":"n2","leaderAddr":%q}`,
			strings.TrimPrefix(leaderURL, "http://"))
	}))
	defer follower.Close()

	c := New([]string{follower.URL})
	result, err := c.Put(context.Background(), "config/demo", "v1")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if result.Index != 7 {
		t.Fatalf("index = %d, want 7", result.Index)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/kv/config/demo" {
		t.Fatalf("path = %q, want /kv/config/demo", gotPath)
	}
	if !strings.Contains(gotValue, `"value":"v1"`) {
		t.Fatalf("body = %q", gotValue)
	}
	if firstID == "" || firstID != secondID {
		t.Fatalf("request IDs differ: first=%q second=%q", firstID, secondID)
	}
}

func TestClientGetNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"ok":false,"error":"key not found"}`)
	}))
	defer server.Close()

	c := New([]string{server.URL})
	result, err := c.Get(context.Background(), "missing")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if result.Found {
		t.Fatal("expected not found")
	}
}

func TestClientList(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/kv" || r.URL.Query().Get("prefix") != "config" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"ok":true,"keys":["config/a","config/b"]}`)
	}))
	defer server.Close()

	c := New([]string{server.URL})
	keys, err := c.List(context.Background(), "config")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 2 || keys[0] != "config/a" {
		t.Fatalf("keys = %v", keys)
	}
}

func TestClientFallsBackToNextSeed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"value":"v","index":3}`)
	}))
	defer server.Close()

	c := New([]string{"http://127.0.0.1:1", server.URL})
	result, err := c.Get(context.Background(), "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !result.Found || result.Value != "v" {
		t.Fatalf("result = %+v", result)
	}
}
