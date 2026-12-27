package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

type fakeEngine struct {
	exists, running, volume bool
	starts                  int
	restarts                int
	startedAt               string
	containerID             string
	stopTimeouts            []string
	labels, volumeLabels    map[string]string
}

func (f *fakeEngine) handler(t *testing.T) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1.45")
		switch {
		case path == "/info":
			fmt.Fprintln(rw, `{"MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
		case path == "/containers/json":
			fmt.Fprintln(rw, `[]`)
		case r.Method == "GET" && strings.HasSuffix(path, "/json"):
			if !f.exists {
				http.Error(rw, "missing", 404)
				return
			}
			id := f.containerID
			if id == "" {
				id = "container-id"
			}
			json.NewEncoder(rw).Encode(map[string]any{"Id": id, "RestartCount": f.restarts, "HostConfig": map[string]int64{"Memory": 128 * 1024 * 1024, "MemorySwap": 128 * 1024 * 1024, "NanoCpus": 500_000_000}, "Config": map[string]any{"Labels": f.labels}, "State": map[string]any{"Running": f.running, "StartedAt": f.startedAt}, "NetworkSettings": map[string]any{"Ports": map[string]any{"25565/udp": []map[string]string{{"HostIp": "0.0.0.0", "HostPort": "25000"}}}}})
		case path == "/images/create":
			fmt.Fprintln(rw, `{"status":"done"}`)
		case r.Method == "GET" && strings.HasPrefix(path, "/volumes/"):
			if !f.volume {
				http.Error(rw, "missing", 404)
				return
			}
			json.NewEncoder(rw).Encode(map[string]any{"Labels": f.volumeLabels})
		case path == "/volumes/create":
			var body struct{ Labels map[string]string }
			json.NewDecoder(r.Body).Decode(&body)
			f.volumeLabels, f.volume = body.Labels, true
			json.NewEncoder(rw).Encode(map[string]any{"Labels": f.volumeLabels})
		case path == "/containers/create":
			var body struct{ Labels map[string]string }
			json.NewDecoder(r.Body).Decode(&body)
			f.labels, f.exists = body.Labels, true
			rw.WriteHeader(201)
			fmt.Fprintln(rw, `{"Id":"container-id"}`)
		case strings.HasSuffix(path, "/start"):
			f.starts++
			f.running = true
			rw.WriteHeader(204)
		case strings.HasSuffix(path, "/restart"):
			f.starts++
			rw.WriteHeader(204)
		case strings.HasSuffix(path, "/stop"):
			f.stopTimeouts = append(f.stopTimeouts, r.URL.Query().Get("t"))
			f.running = false
			rw.WriteHeader(204)
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.URL)
			http.Error(rw, "unexpected", 500)
		}
	}
}

func TestRestartRunsOncePerRevisionAndKillSkipsGracePeriod(t *testing.T) {
	engine := &fakeEngine{}
	server := httptest.NewServer(engine.handler(t))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	w := workloadFixture()
	apply := func(want string) {
		t.Helper()
		if state, err := d.Apply(context.Background(), w); err != nil || state != want {
			t.Fatalf("revision %d: expected %s, got %s %v", w.Revision, want, state, err)
		}
	}
	apply("running")

	w.Revision, w.RestartRevision = 2, 2
	apply("running")
	apply("running") // 每分钟复核不得重复重启。
	if engine.starts != 2 {
		t.Fatalf("expected initial start and one restart, got %d starts", engine.starts)
	}

	engine.stopTimeouts = nil
	w.Revision, w.DesiredState, w.ForceStopRevision = 3, "stopped", 3
	apply("stopped")
	w.Revision, w.DesiredState = 4, "running"
	apply("running")
	w.Revision, w.DesiredState = 5, "stopped"
	apply("stopped")
	if strings.Join(engine.stopTimeouts, ",") != "0,120" {
		t.Fatalf("expected forced then graceful stop, got %v", engine.stopTimeouts)
	}

	// 崩溃后的重启请求由启动完成，之后的复核同样不得再重启。
	w.Revision, w.DesiredState, w.RestartRevision = 6, "running", 6
	apply("running")
	apply("running")
	if engine.starts != 4 {
		t.Fatalf("start must satisfy restart of a stopped container, got %d starts", engine.starts)
	}
}

func TestRestartRecoversAfterLostPowerResponse(t *testing.T) {
	for _, lost := range []string{"/stop", "/start"} {
		t.Run(lost[1:], func(t *testing.T) {
			engine := &fakeEngine{}
			handler := engine.handler(t)
			drop := false
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if drop && strings.HasSuffix(r.URL.Path, lost) {
					drop = false
					handler(httptest.NewRecorder(), r)
					panic(http.ErrAbortHandler) // Docker 已执行，Agent 收不到响应。
				}
				handler(rw, r)
			}))
			defer server.Close()
			dir := t.TempDir()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: dir}
			w := workloadFixture()
			if _, err := d.Apply(context.Background(), w); err != nil {
				t.Fatal(err)
			}
			w.Revision, w.RestartRevision = 2, 2
			drop = true
			if _, err := d.Apply(context.Background(), w); err == nil {
				t.Fatalf("expected lost %s response", lost)
			}
			d = &Docker{client: server.Client(), base: server.URL, stateDir: dir}
			for i := 0; i < 2; i++ {
				if state, err := d.Apply(context.Background(), w); err != nil || state != "running" {
					t.Fatalf("resume: got %s, %v", state, err)
				}
			}
			if engine.starts != 2 || strings.Join(engine.stopTimeouts, ",") != "120" {
				t.Fatalf("wanted one graceful restart, got %d starts and timeouts %v", engine.starts, engine.stopTimeouts)
			}
		})
	}
}

func TestLegacyUnconfirmedRestartRequiresReconciliation(t *testing.T) {
	engine := &fakeEngine{}
	server := httptest.NewServer(engine.handler(t))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	w := workloadFixture()
	if _, err := d.Apply(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	// 模拟发出重启后未收到 Docker 响应：持久标记仍在。
	if err := os.WriteFile(d.marker(w.ID), []byte(`{"Action":"restart"}`), 0600); err != nil {
		t.Fatal(err)
	}
	engine.running = false
	w.Revision, w.RestartRevision = 2, 2
	if _, err := d.Apply(context.Background(), w); err == nil {
		t.Fatal("unconfirmed restart with a stopped container must not be treated as done")
	}
	engine.running = true
	if _, err := d.Apply(context.Background(), w); err == nil {
		t.Fatal("a running container does not prove the old restart finished")
	}
	if engine.starts != 1 {
		t.Fatal("ambiguous legacy restart must not be repeated")
	}
}

func TestGracefulStopExtendsResponseHeaderTimeoutWithoutMutatingClient(t *testing.T) {
	engine := &fakeEngine{exists: true, running: true}
	w := workloadFixture()
	engine.labels = labelsFor(w)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/stop") {
			time.Sleep(25 * time.Millisecond)
		}
		engine.handler(t)(rw, r)
	}))
	defer server.Close()
	transport := server.Client().Transport.(*http.Transport)
	transport.ResponseHeaderTimeout = 5 * time.Millisecond
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	if err := d.mutate(context.Background(), w, "stop", "POST", stopPath(w, "container-id"), nil, nil); err != nil {
		t.Fatalf("graceful stop should outlive the default response timeout: %v", err)
	}
	if got := transport.ResponseHeaderTimeout; got != 5*time.Millisecond {
		t.Fatalf("stop changed shared transport timeout to %s", got)
	}
}

func TestCrashProtectionPersistsAndResetsByRevision(t *testing.T) {
	w := workloadFixture()
	engine := &fakeEngine{exists: true, running: true, labels: labelsFor(w)}
	server := httptest.NewServer(engine.handler(t))
	defer server.Close()
	dir := t.TempDir()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: dir}
	if _, err := d.Apply(t.Context(), w); err != nil {
		t.Fatal(err)
	}

	// 复核主控修订失败时保留保护记录，待确认意图后才能执行停机。
	engine.restarts = crashRestartLimit
	engine.startedAt = time.Now().UTC().Format(time.RFC3339Nano)
	unavailable := errors.New("workload revision unavailable")
	_, err := d.apply(t.Context(), w, func() error { return unavailable })
	if !errors.Is(err, unavailable) || !errors.Is(err, errCrashProtected) || !engine.running || len(engine.stopTimeouts) != 0 {
		t.Fatalf("unconfirmed intent: running=%t stops=%v err=%v", engine.running, engine.stopTimeouts, err)
	}
	d = &Docker{client: server.Client(), base: server.URL, stateDir: dir}
	engine.restarts = 0
	if state, err := d.Apply(t.Context(), w); !errors.Is(err, errCrashProtected) || state != "" {
		t.Fatalf("expected protected revision, got %q %v", state, err)
	}
	if engine.starts != 0 || engine.running || len(engine.stopTimeouts) != 1 {
		t.Fatal("protected workload was not stopped safely", engine.starts, engine.running, engine.stopTimeouts)
	}

	// 同一保护修订在 Agent 重启后仍拒绝启动；新修订会从当前容器计数重新建立基线。
	d = &Docker{client: server.Client(), base: server.URL, stateDir: dir}
	if state, err := d.Apply(t.Context(), w); !errors.Is(err, errCrashProtected) || state != "" {
		t.Fatalf("restart lost protection, got %q %v", state, err)
	}
	w.Revision++
	engine.containerID = "replacement-container"
	engine.running = true
	if state, err := d.Apply(t.Context(), w); err != nil || state != "running" {
		t.Fatalf("new revision should be allowed, got %q %v", state, err)
	}
	if !engine.running || len(engine.stopTimeouts) != 1 {
		t.Fatalf("new revision should bypass old protection, got running=%t stops=%v", engine.running, engine.stopTimeouts)
	}
	next, err := d.readCrash(w.ID)
	if err != nil || next == nil || next.Revision != w.Revision || next.Protected || next.Restarts != 0 {
		t.Fatalf("new revision did not reset crash baseline: %+v %v", next, err)
	}
}

func TestCrashProtectionStopsOnceAfterObservedRestarts(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost-stop-response=%t", lost), func(t *testing.T) {
			w := workloadFixture()
			engine := &fakeEngine{exists: true, running: true, labels: labelsFor(w)}
			d := &Docker{stateDir: t.TempDir()}
			handler := engine.handler(t)
			stopApplied := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/stop") {
					record, err := d.readCrash(w.ID)
					if err != nil || record == nil || !record.Protected {
						t.Errorf("stop preceded durable protection: %+v %v", record, err)
					}
					if lost {
						handler(httptest.NewRecorder(), r)
						close(stopApplied)
						panic(http.ErrAbortHandler)
					}
				}
				handler(rw, r)
			}))
			defer server.Close()
			d.client, d.base = server.Client(), server.URL
			for restart := 0; restart < crashRestartLimit; restart++ {
				engine.restarts = restart
				engine.startedAt = time.Now().UTC().Format(time.RFC3339Nano)
				if state, err := d.Apply(t.Context(), w); err != nil || state != "running" {
					t.Fatalf("restart %d: expected running, got %q %v", restart, state, err)
				}
			}
			engine.restarts = crashRestartLimit
			engine.startedAt = time.Now().UTC().Format(time.RFC3339Nano)
			if state, err := d.Apply(t.Context(), w); state != "" || !errors.Is(err, errCrashProtected) {
				t.Fatalf("threshold did not protect workload: %q %v", state, err)
			}
			if lost {
				<-stopApplied
			}
			if engine.running || engine.starts != 0 || strings.Join(engine.stopTimeouts, ",") != "120" {
				t.Fatalf("expected one graceful stop: running=%t starts=%d stops=%v", engine.running, engine.starts, engine.stopTimeouts)
			}

			// 丢失停机响应后，以实际停止状态续接；容器消失也不能重建保护中的修订。
			d = &Docker{client: server.Client(), base: server.URL, stateDir: d.stateDir}
			if _, err := d.Apply(t.Context(), w); !errors.Is(err, errCrashProtected) {
				t.Fatalf("Agent restart lost protection: %v", err)
			}
			if _, err := os.Stat(d.marker(w.ID)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("confirmed stop retained mutation marker: %v", err)
			}
			engine.exists = false
			if _, err := d.Apply(t.Context(), w); !errors.Is(err, errCrashProtected) {
				t.Fatalf("missing container bypassed protection: %v", err)
			}
			if engine.exists || engine.starts != 0 || len(engine.stopTimeouts) != 1 {
				t.Fatal("protected revision repeated a Docker mutation")
			}
			w.Revision++
			w.DesiredState = "deleted"
			if state, err := d.Apply(t.Context(), w); err != nil || state != "deleted" {
				t.Fatalf("protected workload could not be deleted: %q %v", state, err)
			}
			if _, err := os.Stat(d.crashRecordPath(w.ID)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("confirmed deletion retained protection: %v", err)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestMutationKeepsBoundedDeadlineAfterIntentCancellation(t *testing.T) {
	for _, tc := range []struct {
		action string
		want   time.Duration
	}{{"stop", 150 * time.Second}, {"start", 120 * time.Second}} {
		t.Run(tc.action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			called := false
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				called = true
				cancel() // Docker 已收到变更后，意图取消不能缩短等待回执的期限。
				if err := req.Context().Err(); err != nil {
					t.Fatalf("sent mutation inherited intent cancellation: %v", err)
				}
				deadline, ok := req.Context().Deadline()
				if remaining := time.Until(deadline); !ok || remaining > tc.want || remaining < tc.want-time.Second {
					t.Fatalf("expected %s request deadline, got %s (present=%t)", tc.want, remaining, ok)
				}
				return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader(""))}, nil
			})}
			d := &Docker{client: client, base: "http://docker", stateDir: t.TempDir()}
			w := workloadFixture()
			if err := d.mutate(ctx, w, tc.action, "POST", "/containers/container-id/"+tc.action, nil, nil); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("mutation did not reach Docker")
			}
			if _, err := os.Stat(d.marker(w.ID)); !os.IsNotExist(err) {
				t.Fatalf("confirmed mutation must clear its pending marker: %v", err)
			}
		})
	}
}
