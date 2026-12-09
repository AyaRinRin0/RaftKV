// Package client is a small HTTP client for RaftKV. It keeps a client ID,
// allocates monotonic request IDs, follows leader redirects and retries other
// seeds, so CLI tools and examples do not duplicate this logic.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Result is the outcome of one KV operation.
type Result struct {
	OK    bool
	Value string
	Found bool
	Index int
}

// Client talks to a RaftKV cluster.
type Client struct {
	mu        sync.Mutex
	seeds     []string
	bases     []string
	clientID  string
	requestID uint64
	http      *http.Client
}

// New creates a client from seed HTTP addresses. Addresses without a scheme
// are treated as http://.
func New(seeds []string) *Client {
	normalized := make([]string, 0, len(seeds))
	for _, seed := range seeds {
		seed = strings.TrimSpace(seed)
		if seed == "" {
			continue
		}
		normalized = append(normalized, withScheme(seed))
	}
	if len(normalized) == 0 {
		normalized = []string{"http://127.0.0.1:8001"}
	}
	return &Client{
		seeds:    normalized,
		bases:    append([]string(nil), normalized...),
		clientID: randomClientID(),
		http:     &http.Client{Timeout: 5 * time.Second},
	}
}

// SetClientID overrides the generated client ID.
func (c *Client) SetClientID(id string) {
	if id == "" {
		return
	}
	c.mu.Lock()
	c.clientID = id
	c.mu.Unlock()
}

// Put writes or overwrites key.
func (c *Client) Put(ctx context.Context, key, value string) (Result, error) {
	status, body, err := c.call(ctx, http.MethodPut, "/kv/"+escapeKey(key), map[string]string{"value": value})
	if err != nil {
		return Result{}, err
	}
	if status != http.StatusOK {
		return Result{}, httpError(status, body)
	}
	var reply struct {
		OK    bool `json:"ok"`
		Index int  `json:"index"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return Result{}, err
	}
	return Result{OK: reply.OK, Index: reply.Index}, nil
}

// Get reads one key.
func (c *Client) Get(ctx context.Context, key string) (Result, error) {
	status, body, err := c.call(ctx, http.MethodGet, "/kv/"+escapeKey(key), nil)
	if err != nil {
		return Result{}, err
	}
	if status == http.StatusNotFound {
		return Result{Found: false}, nil
	}
	if status != http.StatusOK {
		return Result{}, httpError(status, body)
	}
	var reply struct {
		OK    bool   `json:"ok"`
		Value string `json:"value"`
		Index int    `json:"index"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return Result{}, err
	}
	return Result{OK: reply.OK, Found: true, Value: reply.Value, Index: reply.Index}, nil
}

// Delete removes key.
func (c *Client) Delete(ctx context.Context, key string) (Result, error) {
	status, body, err := c.call(ctx, http.MethodDelete, "/kv/"+escapeKey(key), nil)
	if err != nil {
		return Result{}, err
	}
	if status != http.StatusOK {
		return Result{}, httpError(status, body)
	}
	var reply struct {
		OK    bool `json:"ok"`
		Index int  `json:"index"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return Result{}, err
	}
	return Result{OK: reply.OK, Index: reply.Index}, nil
}

// List returns keys with the given prefix from the node that answers.
func (c *Client) List(ctx context.Context, prefix string) ([]string, error) {
	path := "/kv"
	if prefix != "" {
		path += "?prefix=" + url.QueryEscape(prefix)
	}
	status, body, err := c.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, httpError(status, body)
	}
	var reply struct {
		Keys []string `json:"keys"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return nil, err
	}
	return reply.Keys, nil
}

// Status returns the raw /status JSON decoded into a map.
func (c *Client) Status(ctx context.Context) (map[string]any, error) {
	status, body, err := c.call(ctx, http.MethodGet, "/status", nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, httpError(status, body)
	}
	var reply map[string]any
	if err := json.Unmarshal(body, &reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (c *Client) call(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	c.mu.Lock()
	clientID := c.clientID
	bases := append([]string(nil), c.bases...)
	c.mu.Unlock()
	if len(bases) == 0 {
		bases = append([]string(nil), c.seeds...)
	}

	c.mu.Lock()
	c.requestID++
	requestID := c.requestID
	c.mu.Unlock()

	var lastErr error
	attempts := len(c.seeds)*2 + 4
	for attempt := 0; attempt < attempts; attempt++ {
		base := bases[0]

		var body io.Reader
		if payload != nil {
			data, err := json.Marshal(payload)
			if err != nil {
				return 0, nil, err
			}
			body = bytes.NewReader(data)
		}

		request, err := http.NewRequestWithContext(ctx, method, base+path, body)
		if err != nil {
			return 0, nil, err
		}
		request.Header.Set("X-Client-ID", clientID)
		request.Header.Set("X-Request-ID", strconv.FormatUint(requestID, 10))
		if payload != nil {
			request.Header.Set("Content-Type", "application/json")
		}

		response, err := c.http.Do(request)
		if err != nil {
			lastErr = err
			// Try the next seed.
			bases = bases[1:]
			if len(bases) == 0 {
				bases = append([]string(nil), c.seeds...)
			}
			continue
		}
		responseBody, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			return 0, nil, readErr
		}

		if response.StatusCode == http.StatusServiceUnavailable {
			var redirect struct {
				LeaderAddr string `json:"leaderAddr"`
			}
			if json.Unmarshal(responseBody, &redirect) == nil && redirect.LeaderAddr != "" {
				leader := withScheme(redirect.LeaderAddr)
				bases = append([]string{leader}, bases...)
				c.mu.Lock()
				c.bases = append([]string{leader}, c.seeds...)
				c.mu.Unlock()
				continue
			}
		}

		// Successful or a non-redirect HTTP error; remember the working base.
		c.mu.Lock()
		c.bases = append([]string{base}, c.seeds...)
		c.mu.Unlock()
		return response.StatusCode, responseBody, nil
	}

	if lastErr != nil {
		return 0, nil, lastErr
	}
	return 0, nil, errors.New("client: all seeds failed")
}

func httpError(status int, body []byte) error {
	return fmt.Errorf("server returned %d: %s", status, strings.TrimSpace(string(body)))
}

func withScheme(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}

// escapeKey keeps "/" as a path separator while escaping other characters.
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
		return fmt.Sprintf("client-%d", time.Now().UnixNano())
	}
	return "client-" + hex.EncodeToString(buf[:])
}
