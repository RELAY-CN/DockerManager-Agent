package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMetricsUseConfirmedContainerAndConsecutiveCounters(t *testing.T) {
	w := workloadFixture()
	w.ObservedState, w.ObservedRevision = "running", w.Revision
	var calls atomic.Int32
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/containers/dm-" + w.ID + "/json":
			json.NewEncoder(out).Encode(map[string]any{"Id": "verified", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
		case "/containers/verified/stats":
			if req.URL.Query().Get("stream") != "false" || req.URL.Query().Get("one-shot") != "true" {
				t.Error("expected one-shot stats")
			}
			i := calls.Add(1)
			cache := "total_inactive_file"
			if i == 3 {
				cache = "inactive_file"
			}
			fmt.Fprintf(out, `{"read":"2026-12-12T00:00:0%dZ","cpu_stats":{"cpu_usage":{"total_usage":%d}},"memory_stats":{"usage":8192,"stats":{"%s":2048}},"networks":{"a":{"rx_bytes":2,"tx_bytes":5},"b":{"rx_bytes":12,"tx_bytes":3}}}`, i, int64(i)*1250000000, cache)
		default:
			http.Error(out, "wrong container", 400)
		}
	}))
	defer engine.Close()
	d := &Docker{client: engine.Client(), base: engine.URL}
	prev := cpuBaseline{}
	for i := 1; i <= 3; i++ {
		m, next, ok, err := d.sample(context.Background(), w, prev)
		if err != nil || ok != (i > 1) {
			t.Fatalf("sample %d: %v, %v", i, ok, err)
		}
		if ok && (m.CPUPercent != 125 || m.MemoryBytes != 6144 || m.NetworkRxBytes != 14 || m.NetworkTxBytes != 8 || m.WorkloadID != w.ID || m.Revision != 1) {
			t.Fatalf("unexpected metrics: %+v", m)
		}
		prev = next
	}
	for _, change := range []func(*cpuBaseline){
		func(p *cpuBaseline) { p.revision++ }, func(p *cpuBaseline) { p.container = "old" }, func(p *cpuBaseline) { p.total = 10000000000 },
	} {
		stale := prev
		change(&stale)
		if _, _, ok, err := d.sample(context.Background(), w, stale); ok || err != nil {
			t.Fatalf("stale baseline accepted: %v, %v", ok, err)
		}
	}
}

func TestMetricsRejectMissingNetworkCounters(t *testing.T) {
	w := workloadFixture()
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/json") {
			json.NewEncoder(out).Encode(map[string]any{"Id": "verified", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return
		}
		fmt.Fprint(out, `{"read":"2026-12-12T00:00:01Z","cpu_stats":{"cpu_usage":{"total_usage":123}},"memory_stats":{"usage":4096},"networks":{"eth0":{"rx_bytes":0}}}`)
	}))
	defer engine.Close()
	d := &Docker{client: engine.Client(), base: engine.URL}
	prev := cpuBaseline{container: "verified", revision: w.Revision, read: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)}
	if _, _, ok, err := d.sample(context.Background(), w, prev); err == nil || ok {
		t.Fatalf("incomplete network metrics accepted: %v, %v", ok, err)
	}
}

func TestMetricsNegotiationSurvivesManagerDowngrade(t *testing.T) {
	w := workloadFixture()
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/_ping") {
			fmt.Fprint(out, "OK")
			return
		}
		fmt.Fprint(out, `{"ID":"stable","MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
	}))
	defer engine.Close()
	var calls atomic.Int32
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		i := calls.Add(1)
		_, sent := body["metrics"]
		if sent != (i == 3) {
			t.Errorf("request %d metrics=%v", i, sent)
		}
		if i == 3 {
			http.Error(out, "unknown field", 400)
			return
		}
		json.NewEncoder(out).Encode(map[string]any{"id": w.NodeID, "metricsSupported": i == 2})
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/register", "/heartbeat", "/heartbeat", "/heartbeat"} {
		r.metrics.pending = []workloadMetrics{{WorkloadID: w.ID, Revision: 1}}
		r.metrics.collected = time.Now()
		if err := r.heartbeat(context.Background(), path); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 5 {
		t.Fatalf("heartbeat retry count %d", calls.Load())
	}
}
