package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"raftkv/client"
)

func requestJSON(t *testing.T, handler http.Handler, path string) (int, map[string]any) {
	t.Helper()

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %s: %v (%s)", path, err, recorder.Body.String())
	}
	return recorder.Code, body
}

func TestDemoServiceReflectsConfigUpdates(t *testing.T) {
	state := &serviceState{}
	handler := newMux(state, "config/demo")

	code, body := requestJSON(t, handler, "/hello")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if body["found"] != false || !strings.Contains(body["message"].(string), "尚未配置") {
		t.Fatalf("unconfigured hello = %v", body)
	}

	state.set(client.Result{Found: true, Value: "v1", Index: 5})
	_, body = requestJSON(t, handler, "/hello")
	if body["message"] != "v1" || body["configIndex"].(float64) != 5 {
		t.Fatalf("hello after v1 = %v", body)
	}

	state.set(client.Result{Found: true, Value: "v2", Index: 6})
	_, body = requestJSON(t, handler, "/hello")
	if body["message"] != "v2" || body["configIndex"].(float64) != 6 {
		t.Fatalf("hello after v2 = %v", body)
	}

	_, body = requestJSON(t, handler, "/config")
	if body["value"] != "v2" || body["found"] != true {
		t.Fatalf("config snapshot = %v", body)
	}

	code, _ = requestJSON(t, handler, "/healthz")
	if code != http.StatusOK {
		t.Fatalf("healthz status = %d", code)
	}
}
