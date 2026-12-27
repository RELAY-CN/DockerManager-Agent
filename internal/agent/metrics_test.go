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
			json.NewEncoder(out).Encode(map[string]any{"Id": "verified", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]any{"Running": true, "StartedAt": "2026-12-12T00:00:00Z"}})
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
		func(p *cpuBaseline) { p.read = p.read.Add(-31 * time.Second) },
		func(p *cpuBaseline) { p.startedAt = "2026-12-11T23:59:59Z" },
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
	var networks string
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/json") {
			json.NewEncoder(out).Encode(map[string]any{"Id": "verified", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return
		}
		fmt.Fprintf(out, `{"read":"2026-12-12T00:00:01Z","cpu_stats":{"cpu_usage":{"total_usage":123}},"memory_stats":{"usage":4096},"networks":%s}`, networks)
	}))
	defer engine.Close()
	d := &Docker{client: engine.Client(), base: engine.URL}
	prev := cpuBaseline{container: "verified", revision: w.Revision, read: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)}
	for _, networks = range []string{`{"eth0":{"rx_bytes":0}}`, `{}`, `null`} {
		if _, _, ok, err := d.sample(context.Background(), w, prev); err == nil || ok {
			t.Fatalf("incomplete network metrics %s accepted: %v, %v", networks, ok, err)
		}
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
	manager := newTestManager(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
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
	r, err := newTestRunner(manager, &Docker{client: engine.Client(), base: engine.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/register", "/heartbeat", "/heartbeat", "/heartbeat"} {
		r.metrics.pending = map[string]pendingMetrics{w.ID: {
			value: workloadMetrics{WorkloadID: w.ID, Revision: 1}, collected: time.Now(),
		}}
		if err := r.heartbeat(context.Background(), path); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 5 {
		t.Fatalf("heartbeat retry count %d", calls.Load())
	}
}

func TestMetricsResumeAfterInterruptedBatch(t *testing.T) {
	workloads := make([]Workload, 40)
	for i := range workloads {
		workloads[i] = workloadFixture()
		workloads[i].ID = fmt.Sprintf("%032x", i+1)
		workloads[i].DesiredState, workloads[i].ObservedState = "running", "running"
		workloads[i].ObservedRevision = workloads[i].Revision
	}
	var round, calls atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// 用进程内传输控制取消时点，避免本机连接排队先耗尽单次采样预算。
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		out := httptest.NewRecorder()
		id := strings.Split(strings.TrimPrefix(req.URL.Path, dockerAPI+"/containers/"), "/")[0]
		if strings.HasPrefix(id, "dm-") {
			if round.Load() == 1 {
				// 阻塞全部执行槽，确保取消发生在第九项派发之前。
				if calls.Add(1) == 8 {
					cancel()
				}
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			w := workloadFixture()
			w.ID = strings.TrimPrefix(id, "dm-")
			json.NewEncoder(out).Encode(map[string]any{"Id": w.ID, "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return out.Result(), nil
		}
		n := round.Load()
		fmt.Fprintf(out, `{"read":"2026-12-12T00:00:0%dZ","cpu_stats":{"cpu_usage":{"total_usage":%d}},"memory_stats":{"usage":%d},"networks":{"eth0":{"rx_bytes":0,"tx_bytes":0}}}`, n, n, n)
		return out.Result(), nil
	})
	r := Runner{docker: &Docker{client: &http.Client{Transport: transport}, base: "http://docker"}}
	r.metrics.supported.Store(true)
	r.sampleBatch(t.Context(), workloads)
	round.Store(1)
	r.sampleBatch(ctx, workloads)
	if calls.Load() != 8 || r.metrics.cursor != workloads[7].ID {
		t.Fatalf("expected eight dispatched before cancellation, got %d, cursor %s", calls.Load(), r.metrics.cursor)
	}
	round.Store(2)
	r.sampleBatch(t.Context(), workloads)
	got := r.metrics.take()
	if len(got) != 32 || r.metrics.cursor != workloads[7].ID {
		t.Fatalf("expected 32 skipped baselines to survive rotation, got %d, cursor %s", len(got), r.metrics.cursor)
	}
	for _, sample := range got {
		if sample.WorkloadID <= workloads[7].ID || sample.MemoryBytes != 2 {
			t.Fatalf("accepted failed or stale sample: %+v", sample)
		}
	}
	round.Store(3)
	r.sampleBatch(t.Context(), workloads)
	round.Store(4)
	workloads[0].Revision++
	workloads[1].ObservedState = "stopped"
	r.sampleBatch(t.Context(), workloads)
	got = r.metrics.take()
	if len(got) != 38 || len(r.metrics.baseline) != 38 {
		t.Fatalf("inactive or stale workloads not pruned: %d samples, %d baselines", len(got), len(r.metrics.baseline))
	}
	for _, sample := range got {
		if sample.WorkloadID <= workloads[1].ID || sample.MemoryBytes != 4 {
			t.Fatalf("expected latest valid sample: %+v", sample)
		}
	}
}

func TestMetricsExpireAndSendOnlyOnce(t *testing.T) {
	now := time.Now()
	sampler := metricSampler{}
	sampler.supported.Store(true)
	sampler.pending = map[string]pendingMetrics{
		"a": {value: workloadMetrics{WorkloadID: "a"}, collected: now.Add(-11 * time.Second)},
		"b": {value: workloadMetrics{WorkloadID: "b"}, collected: now.Add(-time.Second)},
		"c": {value: workloadMetrics{WorkloadID: "c"}, collected: now.Add(-2 * time.Second)},
	}
	got := sampler.take()
	if len(got) != 2 || got[0].WorkloadID == "a" || got[1].WorkloadID == "a" || len(sampler.take()) != 0 {
		t.Fatalf("pending samples expired or repeated: %+v", got)
	}
}
