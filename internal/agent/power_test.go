package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

type fakeEngine struct {
	exists, running, volume bool
	starts                  int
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
			json.NewEncoder(rw).Encode(map[string]any{"Id": "container-id", "HostConfig": map[string]int64{"Memory": 128 * 1024 * 1024, "MemorySwap": 128 * 1024 * 1024, "NanoCpus": 500_000_000}, "Config": map[string]any{"Labels": f.labels}, "State": map[string]any{"Running": f.running}, "NetworkSettings": map[string]any{"Ports": map[string]any{"25565/udp": []map[string]string{{"HostIp": "0.0.0.0", "HostPort": "25000"}}}}})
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
	if strings.Join(engine.stopTimeouts, ",") != "0,30" {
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
			if engine.starts != 2 || strings.Join(engine.stopTimeouts, ",") != "30" {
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
