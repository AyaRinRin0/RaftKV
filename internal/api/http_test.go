package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"raftkv/internal/config"
	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

type fakeStatus struct {
	st raft.Status
}

func (f fakeStatus) Status() raft.Status { return f.st }

type fakeKV struct {
	putFunc     func(ctx context.Context, key, value, clientID string, requestID uint64) (kv.Response, error)
	getFunc     func(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error)
	deleteFunc  func(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error)
	listFunc    func(prefix string) []string
	lastKey     string
	lastValue   string
	lastClient  string
	lastRequest uint64
}

func (f *fakeKV) Put(ctx context.Context, key, value, clientID string, requestID uint64) (kv.Response, error) {
	f.lastKey, f.lastValue, f.lastClient, f.lastRequest = key, value, clientID, requestID
	if f.putFunc != nil {
		return f.putFunc(ctx, key, value, clientID, requestID)
	}
	return kv.Response{OK: true, Index: 1}, nil
}

func (f *fakeKV) Get(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error) {
	f.lastKey, f.lastClient, f.lastRequest = key, clientID, requestID
	if f.getFunc != nil {
		return f.getFunc(ctx, key, clientID, requestID)
	}
	return kv.Response{OK: true, Found: true, Value: "v", Index: 2}, nil
}

func (f *fakeKV) Delete(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error) {
	f.lastKey, f.lastClient, f.lastRequest = key, clientID, requestID
	if f.deleteFunc != nil {
		return f.deleteFunc(ctx, key, clientID, requestID)
	}
	return kv.Response{OK: true, Index: 3}, nil
}

func (f *fakeKV) List(prefix string) []string {
	if f.listFunc != nil {
		return f.listFunc(prefix)
	}
	return nil
}

func testConfig() *config.Config {
	return &config.Config{
		ID:       "n1",
		HTTPAddr: "127.0.0.1:8001",
		RPCAddr:  "127.0.0.1:9001",
		DataDir:  "data/n1",
		Peers: []config.Peer{
			{ID: "n1", HTTPAddr: "127.0.0.1:8001", RPCAddr: "127.0.0.1:9001"},
			{ID: "n2", HTTPAddr: "127.0.0.1:8002", RPCAddr: "127.0.0.1:9002"},
		},
	}
}

func newHandler(status StatusSource, service KVService) http.Handler {
	return New(testConfig(), status, service).Handler()
}

func decodeBody(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body %q: %v", recorder.Body.String(), err)
	}
	return body
}

func TestPutHandler(t *testing.T) {
	service := &fakeKV{putFunc: func(context.Context, string, string, string, uint64) (kv.Response, error) {
		return kv.Response{OK: true, Index: 7}, nil
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodPut, "/kv/course", strings.NewReader(`{"value":"software engineering"}`))
	request.Header.Set("X-Client-ID", "client-1")
	request.Header.Set("X-Request-ID", "42")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", recorder.Code, recorder.Body.String())
	}
	body := decodeBody(t, recorder)
	if body["ok"] != true || body["index"].(float64) != 7 {
		t.Fatalf("body = %v, want ok/index 7", body)
	}
	if service.lastKey != "course" || service.lastValue != "software engineering" {
		t.Fatalf("service got key=%q value=%q", service.lastKey, service.lastValue)
	}
	if service.lastClient != "client-1" || service.lastRequest != 42 {
		t.Fatalf("service got client=%q request=%d", service.lastClient, service.lastRequest)
	}
}

func TestPutKeyWithSlashHandler(t *testing.T) {
	service := &fakeKV{putFunc: func(context.Context, string, string, string, uint64) (kv.Response, error) {
		return kv.Response{OK: true, Index: 5}, nil
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodPut, "/kv/config/demo", strings.NewReader(`{"value":"v1"}`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", recorder.Code, recorder.Body.String())
	}
	if service.lastKey != "config/demo" {
		t.Fatalf("key = %q, want config/demo", service.lastKey)
	}
}

func TestGetHandler(t *testing.T) {
	service := &fakeKV{getFunc: func(context.Context, string, string, uint64) (kv.Response, error) {
		return kv.Response{OK: true, Found: true, Value: "se", Index: 8}, nil
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodGet, "/kv/course", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := decodeBody(t, recorder)
	if body["value"] != "se" || body["index"].(float64) != 8 {
		t.Fatalf("body = %v, want value se/index 8", body)
	}
}

func TestGetNotFoundHandler(t *testing.T) {
	service := &fakeKV{getFunc: func(context.Context, string, string, uint64) (kv.Response, error) {
		return kv.Response{OK: true, Found: false}, nil
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodGet, "/kv/missing", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
}

func TestDeleteHandler(t *testing.T) {
	service := &fakeKV{deleteFunc: func(context.Context, string, string, uint64) (kv.Response, error) {
		return kv.Response{OK: true, Index: 9}, nil
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodDelete, "/kv/course", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := decodeBody(t, recorder)
	if body["index"].(float64) != 9 {
		t.Fatalf("body = %v, want index 9", body)
	}
}

func TestListHandler(t *testing.T) {
	service := &fakeKV{listFunc: func(prefix string) []string {
		if prefix != "course" {
			t.Fatalf("prefix = %q, want course", prefix)
		}
		return []string{"course", "course2"}
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodGet, "/kv?prefix=course", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := decodeBody(t, recorder)
	keys, ok := body["keys"].([]any)
	if !ok || len(keys) != 2 || keys[0] != "course" {
		t.Fatalf("keys = %v", body["keys"])
	}
}

func TestNotLeaderHandler(t *testing.T) {
	service := &fakeKV{putFunc: func(context.Context, string, string, string, uint64) (kv.Response, error) {
		return kv.Response{}, &raft.NotLeaderError{LeaderID: "n2"}
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodPut, "/kv/x", strings.NewReader(`{"value":"1"}`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	body := decodeBody(t, recorder)
	if body["leader"] != "n2" || body["leaderAddr"] != "127.0.0.1:8002" {
		t.Fatalf("body = %v, want leader n2 and its http addr", body)
	}
}

func TestTimeoutHandler(t *testing.T) {
	service := &fakeKV{putFunc: func(context.Context, string, string, string, uint64) (kv.Response, error) {
		return kv.Response{}, context.DeadlineExceeded
	}}
	handler := newHandler(fakeStatus{}, service)

	request := httptest.NewRequest(http.MethodPut, "/kv/x", strings.NewReader(`{"value":"1"}`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", recorder.Code)
	}
}

func TestInvalidBodyHandler(t *testing.T) {
	handler := newHandler(fakeStatus{}, &fakeKV{})
	request := httptest.NewRequest(http.MethodPut, "/kv/x", strings.NewReader(`{`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
}

func TestStatusHandler(t *testing.T) {
	status := fakeStatus{st: raft.Status{
		ID: "n1", Role: "leader", Term: 3, LeaderID: "n1",
		CommitIndex: 4, LastApplied: 4, LastLogIndex: 5, LastLogTerm: 2,
		BaseIndex: 0, LastSnapshotIndex: 0,
	}}
	handler := newHandler(status, &fakeKV{})

	request := httptest.NewRequest(http.MethodGet, "/status", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := decodeBody(t, recorder)
	if body["role"] != "leader" || body["term"].(float64) != 3 || body["commitIndex"].(float64) != 4 {
		t.Fatalf("body = %v", body)
	}
	if body["leader"] != "n1" {
		t.Fatalf("leader = %v, want n1", body["leader"])
	}
}

func TestStatusIncludesLeaderAddr(t *testing.T) {
	status := fakeStatus{st: raft.Status{ID: "n1", Role: "follower", LeaderID: "n2"}}
	handler := newHandler(status, &fakeKV{})

	request := httptest.NewRequest(http.MethodGet, "/status", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	body := decodeBody(t, recorder)
	if body["leaderAddr"] != "127.0.0.1:8002" {
		t.Fatalf("leaderAddr = %v, want 127.0.0.1:8002", body["leaderAddr"])
	}
}

type metricsStatus struct {
	fakeStatus
	metrics raft.Metrics
}

func (m metricsStatus) Metrics() raft.Metrics { return m.metrics }

type metricsKV struct {
	*fakeKV
	metrics kv.Metrics
}

func (m metricsKV) Metrics() kv.Metrics { return m.metrics }

func TestMetricsHandler(t *testing.T) {
	status := metricsStatus{
		fakeStatus: fakeStatus{st: raft.Status{
			ID: "n1", Role: "leader", Term: 5, CommitIndex: 9, LastApplied: 9,
			Peers: []raft.PeerStatus{{ID: "n2", Reachable: true, Known: true}},
		}},
		metrics: raft.Metrics{Elections: 2, LeaderChanges: 1, Snapshots: 3},
	}
	service := metricsKV{fakeKV: &fakeKV{}, metrics: kv.Metrics{Puts: 10, Gets: 4, DedupHits: 2}}

	handler := newHandler(status, service)
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := recorder.Body.String()
	for _, want := range []string{
		"raftkv_raft_term 5",
		"raftkv_raft_role{role=\"leader\"} 1",
		"raftkv_raft_commit_index 9",
		"raftkv_peer_reachable{peer=\"n2\"} 1",
		"raftkv_raft_elections_total 2",
		"raftkv_kv_puts_total 10",
		"raftkv_kv_dedup_hits_total 2",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics body missing %q:\n%s", want, body)
		}
	}
}

func TestStatusPeerHealth(t *testing.T) {
	status := fakeStatus{st: raft.Status{
		ID: "n1", LeaderID: "n2",
		Peers: []raft.PeerStatus{
			{ID: "n2", Reachable: true, Known: true},
			{ID: "n3", Reachable: false, Known: true},
		},
	}}
	handler := newHandler(status, &fakeKV{})

	request := httptest.NewRequest(http.MethodGet, "/status", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	body := decodeBody(t, recorder)
	peers, ok := body["peers"].([]any)
	if !ok || len(peers) != 2 {
		t.Fatalf("peers = %v", body["peers"])
	}
	first := peers[0].(map[string]any)
	if first["id"] != "n2" || first["reachable"] != true || first["known"] != true {
		t.Fatalf("first peer = %v", first)
	}
}

func TestAdminKillHandler(t *testing.T) {
	cfg := testConfig()
	cfg.EnableAdmin = true
	server := New(cfg, fakeStatus{}, &fakeKV{})
	called := false
	server.SetKillFunc(func() { called = true })
	handler := server.Handler()

	request := httptest.NewRequest(http.MethodPost, "/admin/kill", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if !called {
		t.Fatal("kill callback was not invoked")
	}
}

func TestAdminKillDisabled(t *testing.T) {
	handler := newHandler(fakeStatus{}, &fakeKV{})
	request := httptest.NewRequest(http.MethodPost, "/admin/kill", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 when admin is disabled", recorder.Code)
	}
}

func TestConsoleIndexServed(t *testing.T) {
	handler := newHandler(fakeStatus{}, &fakeKV{})
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "RaftKV") {
		t.Fatalf("index body does not look like the console: %q", recorder.Body.String())
	}
}

func TestCORSPreflight(t *testing.T) {
	handler := newHandler(fakeStatus{}, &fakeKV{})
	request := httptest.NewRequest(http.MethodOptions, "/kv/x", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", recorder.Code)
	}
	if recorder.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("missing CORS allow-origin header")
	}
}
