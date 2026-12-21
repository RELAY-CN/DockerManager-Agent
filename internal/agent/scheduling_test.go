package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBlockedPullDoesNotBlockDeletionAndCancelledRevisionCannotCreate(t *testing.T) {
	first := workloadFixture()
	// 这两个合法 ID 的 SHA-256 首字节相同，旧条带锁会把不同实例串行化。
	first.ID = fmt.Sprintf("%032x", 4)
	second := first
	second.ID = fmt.Sprintf("%032x", 10)
	second.DesiredState = "deleted"
	var cancelled atomic.Bool
	var creates atomic.Int32
	pulling, deleted := make(chan struct{}), make(chan struct{}, 1)
	docker := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/info":
			fmt.Fprintln(out, `{"ID":"engine","MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
		case "/containers/json":
			fmt.Fprintln(out, `[]`)
		case "/images/create":
			close(pulling)
			<-req.Context().Done()
		case "/containers/create":
			creates.Add(1)
			http.Error(out, "must not create", 500)
		default:
			http.Error(out, "absent", 404)
		}
	}))
	defer docker.Close()
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		latest := first
		if cancelled.Load() {
			latest.Revision++
			latest.DesiredState = "deleted"
		}
		switch req.URL.Path {
		case "/api/v1/agent/workloads":
			items := []Workload{latest}
			select {
			case <-pulling:
				items = append(items, second)
			default:
			}
			json.NewEncoder(out).Encode(map[string]any{"items": items})
		case "/api/v1/agent/workloads/" + first.ID:
			json.NewEncoder(out).Encode(latest)
		case "/api/v1/agent/workloads/" + second.ID:
			json.NewEncoder(out).Encode(second)
		case "/api/v1/agent/workloads/" + second.ID + "/report":
			deleted <- struct{}{}
			fmt.Fprintln(out, `{}`)
		default:
			fmt.Fprintln(out, `{}`)
		}
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: docker.Client(), base: docker.URL, stateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r.nodeID, r.engineID = first.NodeID, "engine"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer r.stopExecutions()
	if err = r.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pulling:
	case <-time.After(2 * time.Second):
		t.Fatal("pull not started")
	}
	if err = r.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-deleted:
	case <-time.After(2 * time.Second):
		t.Fatal("delete blocked by image pull")
	}
	cancelled.Store(true)
	if err = r.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.tasks[first.ID].done:
	case <-time.After(2 * time.Second):
		t.Fatal("stale execution not cancelled")
	}
	if err = r.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.tasks[first.ID].done:
	case <-time.After(2 * time.Second):
		t.Fatal("cancel not reconciled")
	}
	if creates.Load() != 0 {
		t.Fatal("cancelled revision created a container")
	}
}

func TestReconcileRotatesRetriesIndependently(t *testing.T) {
	var items []Workload
	for i := 1; i <= 10; i++ {
		w := workloadFixture()
		w.ID = fmt.Sprintf("%032x", i)
		if i > 5 {
			w.DesiredState = "stopped"
		}
		items = append(items, w)
	}
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		fmt.Fprint(out, `{"ID":"stable"}`)
	}))
	defer engine.Close()
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1/agent/workloads" {
			json.NewEncoder(out).Encode(map[string]any{"items": items})
			return
		}
		// 每个实例都在确认意图时失败，下一轮仍要给后续实例执行机会。
		http.Error(out, "unavailable", http.StatusServiceUnavailable)
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL})
	if err != nil {
		t.Fatal(err)
	}
	r.nodeID, r.engineID = items[0].NodeID, "stable"
	defer r.stopExecutions()
	for round := range 2 {
		if err = r.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, task := range r.tasks {
			<-task.done
			task.retryAt = time.Time{} // 模拟退避已结束，允许前一批再次竞争。
		}
		if round == 0 && (len(r.tasks) != 8 || r.tasks[items[4].ID] != nil || r.tasks[items[9].ID] != nil) {
			t.Fatal("expected four running and four stop tasks in the first round")
		}
	}
	for _, w := range items {
		if r.tasks[w.ID] == nil {
			t.Errorf("retries starved %s workload %s", w.DesiredState, w.ID)
		}
	}
}

func TestCommandExpiresWaitingForSameWorkload(t *testing.T) {
	r := &Runner{}
	w := workloadFixture()
	unlock, err := r.lockControl(t.Context(), w.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	command := controlCommand{WorkloadID: w.ID, Revision: w.Revision, ExpiresAt: time.Now().Add(100 * time.Millisecond)}
	done := make(chan error, 1)
	go func() {
		_, err := r.executeCommand(t.Context(), command)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected command deadline, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expired command still waiting for workload lock")
	}
}

func TestStoppedMissingContainerDoesNotPull(t *testing.T) {
	w := workloadFixture()
	w.DesiredState = "stopped"
	s := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" {
			t.Error("stopped workload mutated Docker")
		}
		if strings.HasSuffix(req.URL.Path, "/containers/json") {
			fmt.Fprintln(out, `[]`)
		} else {
			http.Error(out, "absent", 404)
		}
	}))
	defer s.Close()
	d := &Docker{client: s.Client(), base: s.URL, stateDir: t.TempDir()}
	state, err := d.Apply(context.Background(), w)
	if state != "stopped" || err != nil {
		t.Fatalf("expected absent stopped: %s %v", state, err)
	}
}

func TestReportRejectsDriftOnFinalInspection(t *testing.T) {
	for _, mode := range []string{"exited", "started", "resources", "ports", "loopback", "unexpected"} {
		t.Run(mode, func(t *testing.T) {
			w := workloadFixture()
			if mode == "started" {
				w.DesiredState = "stopped"
			}
			var reads atomic.Int32
			engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if strings.HasSuffix(req.URL.Path, "/info") {
					fmt.Fprint(out, `{"ID":"stable"}`)
					return
				}
				if !strings.HasSuffix(req.URL.Path, "/containers/dm-"+w.ID+"/json") {
					t.Errorf("unexpected Docker call: %s", req.URL)
					http.Error(out, "unexpected", 500)
					return
				}
				f := fakeEngine{exists: true, running: w.DesiredState == "running", labels: labelsFor(w)}
				if reads.Add(1) < 3 {
					f.handler(t)(out, req)
					return
				}
				// 收敛检查已通过，回执取证时容器才发生变化。
				rec := httptest.NewRecorder()
				f.handler(t)(rec, req)
				var c inspection
				if err := json.NewDecoder(rec.Body).Decode(&c); err != nil {
					t.Error(err)
				}
				c.State.StartedAt = time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
				switch mode {
				case "resources":
					c.HostConfig.MemorySwap = 0
				case "ports":
					c.NetworkSettings.Ports = nil
				case "loopback":
					c.NetworkSettings.Ports["25565/udp"][0].HostIP = "127.0.0.1"
				case "unexpected":
					c.NetworkSettings.Ports["5123/tcp"] = c.NetworkSettings.Ports["25565/udp"]
				default:
					c.State.Running = !c.State.Running
				}
				json.NewEncoder(out).Encode(c)
			}))
			defer engine.Close()
			var reports atomic.Int32
			manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if req.Method == "POST" {
					reports.Add(1)
					var report Report
					if err := json.NewDecoder(req.Body).Decode(&report); err != nil || report.State != "error" || report.Error == "" || report.Revision != w.Revision {
						t.Errorf("unconfirmed report: %+v %v", report, err)
					}
				}
				json.NewEncoder(out).Encode(w)
			}))
			defer manager.Close()
			r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL, stateDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			r.nodeID, r.engineID = w.NodeID, "stable"
			if err := r.execute(t.Context(), w); err == nil || reports.Load() != 1 || reads.Load() != 3 {
				t.Fatalf("expected one error report after drift: %v", err)
			}
		})
	}
}

func TestRunningReportRequiresStableProcess(t *testing.T) {
	for _, mode := range []string{"stable", "already-running", "changed-start", "recreated", "missing-start", "zero-start", "future-start", "crashed", "delayed-crash", "resources", "ports", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := workloadFixture()
			success := mode == "stable" || mode == "already-running"
			var reads, reports atomic.Int32
			// 在取证时开始计时，避免慢机上搭建测试服务耗尽观察期。
			started := sync.OnceValue(time.Now)
			engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if strings.HasSuffix(req.URL.Path, "/info") {
					fmt.Fprint(out, `{"ID":"stable"}`)
					return
				}
				if req.Method != "GET" || !strings.HasSuffix(req.URL.Path, "/containers/dm-"+w.ID+"/json") {
					t.Errorf("unexpected Docker request: %s", req.URL)
					http.Error(out, "unexpected", 500)
					return
				}
				f := fakeEngine{exists: true, running: true, labels: labelsFor(w)}
				n := reads.Add(1)
				if n < 3 {
					f.handler(t)(out, req)
					return
				}
				rec := httptest.NewRecorder()
				f.handler(t)(rec, req)
				var c inspection
				if err := json.NewDecoder(rec.Body).Decode(&c); err != nil {
					t.Error(err)
					return
				}
				c.State.StartedAt = started().UTC().Format(time.RFC3339Nano)
				switch mode {
				case "already-running":
					c.State.StartedAt = started().Add(-time.Minute).Format(time.RFC3339Nano)
				case "missing-start":
					c.State.StartedAt = ""
				case "zero-start":
					c.State.StartedAt = "0001-01-01T00:00:00Z"
				case "future-start":
					c.State.StartedAt = started().Add(time.Hour).Format(time.RFC3339Nano)
				case "delayed-crash":
					// Docker 在观察期内取样，但旧快照到达 Agent 时已经过了观察期。
					if n == 3 {
						time.Sleep(startupWindow)
					}
				case "cancelled":
					time.AfterFunc(100*time.Millisecond, cancel)
				}
				if n > 3 {
					switch mode {
					case "changed-start":
						c.State.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
					case "recreated":
						c.ID = "replacement"
					case "crashed", "delayed-crash":
						c.State.Restarting, c.State.ExitCode, c.State.OOMKilled, c.RestartCount = true, 137, true, 3
					case "resources":
						c.HostConfig.MemorySwap = 0
					case "ports":
						c.NetworkSettings.Ports = nil
					}
				}
				json.NewEncoder(out).Encode(c)
			}))
			defer engine.Close()
			manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if req.Method == "POST" {
					reports.Add(1)
					var report Report
					if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
						t.Error(err)
					}
					if success {
						if report.State != "running" || report.Resources == nil || *report.Resources != w.resources() || time.Since(started()) < 2*time.Second && mode == "stable" {
							t.Errorf("stable process was not confirmed: %+v", report)
						}
					} else if report.State != "error" || report.Error == "" || report.Resources != nil {
						t.Errorf("confirmed unstable process: %+v", report)
					}
					if (mode == "crashed" || mode == "delayed-crash") && (!strings.Contains(report.Error, "exitCode=137") || !strings.Contains(report.Error, "oomKilled=true") || !strings.Contains(report.Error, "restartCount=3")) {
						t.Errorf("missing crash details: %+v", report)
					}
				}
				json.NewEncoder(out).Encode(w)
			}))
			defer manager.Close()
			r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL, stateDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			r.nodeID, r.engineID = w.NodeID, "stable"
			err = r.execute(ctx, w)
			if mode == "cancelled" {
				if !errors.Is(err, context.Canceled) || reports.Load() != 0 {
					t.Fatal("cancelled revision reported", err, reports.Load())
				}
			} else if reports.Load() != 1 || (err == nil) != success || mode == "stable" && reads.Load() != 4 || mode == "already-running" && reads.Load() != 3 {
				t.Fatalf("unexpected confirmation: %d reports, %d inspections, %v", reports.Load(), reads.Load(), err)
			}
		})
	}
}

func TestPausedOrRestartingIsNotAnActiveGame(t *testing.T) {
	for _, status := range []string{"Paused", "Restarting"} {
		t.Run(status, func(t *testing.T) {
			w := workloadFixture()
			w.Spec.Ports = nil
			engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if !strings.HasSuffix(req.URL.Path, "/containers/dm-"+w.ID+"/json") {
					t.Errorf("unexpected Docker call: %s", req.URL)
					http.Error(out, "unexpected", 500)
					return
				}
				json.NewEncoder(out).Encode(map[string]any{
					"Id": "game", "Config": map[string]any{"Labels": labelsFor(w)},
					"State":      map[string]bool{"Running": true, status: true},
					"HostConfig": map[string]int64{"Memory": 128 << 20, "MemorySwap": 128 << 20, "NanoCpus": 500_000_000},
				})
			}))
			defer engine.Close()
			d := &Docker{client: engine.Client(), base: engine.URL, stateDir: t.TempDir()}
			if state, err := d.Apply(t.Context(), w); err == nil || state != "" {
				t.Errorf("confirmed %s game as %q", status, state)
			}
			if _, _, ok, err := d.sample(t.Context(), w, cpuBaseline{}); err == nil || ok {
				t.Error("accepted inactive game sample")
			}
			if err := d.SendConsoleCommand(t.Context(), w, []byte("hello")); err == nil || !strings.Contains(err.Error(), "running container") {
				t.Errorf("expected console rejection, got %v", err)
			}
		})
	}
}

func TestMissingUpgradedContainerCannotConfirmOrRepeatStop(t *testing.T) {
	w := workloadFixture()
	w.DesiredState = "stopped"
	w.Resources = &Resources{CPUMillis: 750, MemoryMiB: 192}
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/info":
			fmt.Fprint(out, `{"ID":"stable"}`)
		case "/containers/json":
			fmt.Fprint(out, `[]`)
		default:
			http.Error(out, "absent", 404)
		}
	}))
	defer engine.Close()
	var reports atomic.Int32
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.Method == "POST" {
			reports.Add(1)
			var report Report
			if err := json.NewDecoder(req.Body).Decode(&report); err != nil || report.State != "error" || report.Error == "" {
				t.Errorf("missing resource evidence: %+v %v", report, err)
			}
		}
		json.NewEncoder(out).Encode(w)
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL, stateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r.nodeID, r.engineID = w.NodeID, "stable"
	if err = r.execute(context.Background(), w); err == nil || reports.Load() != 1 {
		t.Fatalf("unconfirmed upgrade: %v", err)
	}
	confirmed := w
	confirmed.ObservedState, confirmed.ObservedRevision = "stopped", w.Revision
	if err = r.execute(context.Background(), confirmed); err != nil || reports.Load() != 1 {
		t.Fatalf("repeated stop after source removal: %v", err)
	}
}
