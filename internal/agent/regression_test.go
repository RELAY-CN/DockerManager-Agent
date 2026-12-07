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
)

func TestRenamedContainerIsDeletedByLabel(t *testing.T) {
	w := workloadFixture()
	w.DesiredState = "deleted"
	w.Spec.DataPath = "/etc/old-invalid-spec"
	exists := true
	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, dockerAPI)
		switch {
		case path == "/containers/dm-"+w.ID+"/json":
			fmt.Fprintln(out, `{"Id":"foreign","Config":{"Labels":{}},"State":{"Running":true}}`)
		case path == "/containers/json":
			if exists {
				fmt.Fprintln(out, `[{"Id":"renamed-id"}]`)
			} else {
				fmt.Fprintln(out, `[]`)
			}
		case path == "/containers/renamed-id/json":
			json.NewEncoder(out).Encode(map[string]any{"Id": "renamed-id", "Config": map[string]any{"Labels": map[string]string{ownerLabel: w.ID}}, "State": map[string]bool{"Running": false}})
		case path == "/containers/renamed-id" && r.Method == "DELETE":
			exists = false
			deleted = true
			out.WriteHeader(204)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.Error(out, "unexpected", 500)
		}
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	state, err := d.Apply(context.Background(), w)
	if err != nil || state != "deleted" || !deleted {
		t.Fatalf("expected renamed legacy container deleted: %s %v", state, err)
	}
}

func TestRunnerContinuesPagesAfterStaleReport(t *testing.T) {
	first := workloadFixture()
	first.DesiredState = "deleted"
	second := first
	second.ID = strings.Repeat("c", 32)
	pages := 0
	var reports atomic.Int32
	docker := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/info") {
			fmt.Fprintln(out, `{"ID":"engine-original","MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
		} else if strings.HasSuffix(r.URL.Path, "/containers/json") {
			fmt.Fprintln(out, `[]`)
		} else {
			http.Error(out, "missing", 404)
		}
	}))
	defer docker.Close()
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+strings.Repeat("t", 32) {
			t.Error("missing authentication")
		}
		if strings.HasSuffix(r.URL.Path, "/report") {
			if reports.Add(1) == 1 {
				out.WriteHeader(409)
			} else {
				fmt.Fprintln(out, `{}`)
			}
			return
		}
		if strings.HasSuffix(r.URL.Path, "/"+first.ID) {
			json.NewEncoder(out).Encode(first)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/"+second.ID) {
			json.NewEncoder(out).Encode(second)
			return
		}
		pages++
		if r.URL.Query().Get("after") == "" {
			json.NewEncoder(out).Encode(map[string]any{"items": []Workload{first}, "next": first.ID})
		} else {
			json.NewEncoder(out).Encode(map[string]any{"items": []Workload{second}})
		}
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: docker.Client(), base: docker.URL, stateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r.nodeID = first.NodeID
	r.engineID = "engine-original"
	if err = r.reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, task := range r.tasks {
		<-task.done
	}
	if pages != 2 || reports.Load() != 2 {
		t.Fatalf("expected 2 pages and reports, got %d %d", pages, reports.Load())
	}
}

func TestRunnerRejectsReplacementEngine(t *testing.T) {
	var changed, reportedReady atomic.Bool
	var mutations atomic.Int32
	nodeID := workloadFixture().NodeID
	docker := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/info":
			id := "original"
			if changed.Load() {
				id = "replacement"
			}
			json.NewEncoder(out).Encode(map[string]any{"ID": id, "MemoryLimit": true, "SwapLimit": true, "CPUCfsQuota": true, "PidsLimit": true})
		case "/_ping":
			fmt.Fprint(out, "OK")
		default:
			mutations.Add(1)
			http.Error(out, "must not touch workload", 500)
		}
	}))
	defer docker.Close()
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/workloads") {
			json.NewEncoder(out).Encode(map[string]any{"items": []Workload{workloadFixture()}})
			return
		}
		var body struct {
			Ready bool `json:"ready"`
		}
		json.NewDecoder(req.Body).Decode(&body)
		reportedReady.Store(body.Ready)
		json.NewEncoder(out).Encode(map[string]string{"id": nodeID})
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: docker.Client(), base: docker.URL, stateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.heartbeat(context.Background(), "/register"); err != nil {
		t.Fatal(err)
	}
	changed.Store(true)
	if err = r.heartbeat(context.Background(), "/heartbeat"); err == nil || reportedReady.Load() {
		t.Fatalf("expected replacement engine reported not ready: %v", err)
	}
	if err = r.reconcile(context.Background()); err == nil || mutations.Load() != 0 {
		t.Fatalf("expected replacement engine fenced: err=%v requests=%d", err, mutations.Load())
	}
}
