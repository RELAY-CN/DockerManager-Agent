package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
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
