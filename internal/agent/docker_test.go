package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func workloadFixture() Workload {
	return Workload{ID: strings.Repeat("a", 32), NodeID: strings.Repeat("b", 32), Revision: 1, DesiredState: "running", Spec: Spec{Name: "server", Image: "alpine:3.21", CPUMillis: 500, MemoryMiB: 128, DataPath: "/data", Ports: []Port{{ContainerPort: 25565, Protocol: "udp", HostPort: 25000}}}}
}

func TestDockerReplayKeepsOneContainerAndVolume(t *testing.T) {
	w := workloadFixture()
	exists, running, volume := false, false, false
	creates, deletes := 0, 0
	labels := map[string]string{}
	volumeLabels := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1.45")
		switch {
		case path == "/info":
			fmt.Fprintln(rw, `{"MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
		case path == "/containers/json":
			fmt.Fprintln(rw, `[]`)
		case r.Method == "GET" && strings.HasSuffix(path, "/json"):
			if !exists {
				http.Error(rw, "missing", 404)
				return
			}
			json.NewEncoder(rw).Encode(map[string]any{"Id": "container-id", "HostConfig": map[string]int64{"Memory": 128 * 1024 * 1024, "MemorySwap": 128 * 1024 * 1024, "NanoCpus": 500_000_000}, "Config": map[string]any{"Labels": labels}, "State": map[string]any{"Running": running}, "NetworkSettings": map[string]any{"Ports": map[string]any{"25565/udp": []map[string]string{{"HostIp": "0.0.0.0", "HostPort": "25000"}}}}})
		case path == "/images/create":
			fmt.Fprintln(rw, `{"status":"done"}`)
		case r.Method == "GET" && strings.HasPrefix(path, "/volumes/"):
			if !volume {
				http.Error(rw, "missing", 404)
				return
			}
			json.NewEncoder(rw).Encode(map[string]any{"Labels": volumeLabels})
		case path == "/volumes/create":
			var body struct{ Labels map[string]string }
			json.NewDecoder(r.Body).Decode(&body)
			volumeLabels = body.Labels
			volume = true
			json.NewEncoder(rw).Encode(map[string]any{"Labels": volumeLabels})
		case path == "/containers/create":
			var body struct {
				Labels     map[string]string
				HostConfig struct {
					Memory       int64
					NanoCPUs     int64
					Privileged   bool
					Binds        []string
					CapDrop      []string
					Mounts       []struct{ VolumeOptions *struct{ NoCopy bool } }
					PortBindings map[string][]map[string]string
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			labels = body.Labels
			if len(body.HostConfig.Mounts) != 1 || body.HostConfig.Mounts[0].VolumeOptions != nil {
				t.Error("ordinary creation must retain image volume initialization")
			}
			if body.HostConfig.Memory != 128*1024*1024 || body.HostConfig.NanoCPUs != 500_000_000 || body.HostConfig.Privileged || len(body.HostConfig.Binds) != 0 || len(body.HostConfig.CapDrop) != 1 || body.HostConfig.PortBindings["25565/udp"][0]["HostPort"] != "25000" {
				t.Error("unsafe or incorrect Docker create configuration")
			}
			if exists {
				http.Error(rw, "conflict", 409)
				return
			}
			exists = true
			creates++
			rw.WriteHeader(201)
			fmt.Fprintln(rw, `{"Id":"container-id"}`)
		case strings.HasSuffix(path, "/start"):
			running = true
			rw.WriteHeader(204)
		case strings.HasSuffix(path, "/stop"):
			running = false
			rw.WriteHeader(204)
		case r.Method == "DELETE" && path == "/containers/container-id":
			if r.URL.Query().Get("v") == "true" {
				t.Error("must preserve data volume")
			}
			exists = false
			deletes++
			rw.WriteHeader(204)
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.URL)
			http.Error(rw, "unexpected", 500)
		}
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	for i := 0; i < 2; i++ {
		state, err := d.Apply(context.Background(), w)
		if err != nil || state != "running" {
			t.Fatalf("expected running, got %s %v", state, err)
		}
	}
	if creates != 1 {
		t.Fatalf("expected one container, got %d", creates)
	}
	w.DesiredState = "deleted"
	w.Revision++
	for i := 0; i < 2; i++ {
		state, err := d.Apply(context.Background(), w)
		if err != nil || state != "deleted" {
			t.Fatalf("expected deleted, got %s %v", state, err)
		}
	}
	if !volume || deletes != 1 {
		t.Fatalf("expected retained volume and one delete: volume=%v deletes=%d", volume, deletes)
	}
}

func TestDockerDoesNotTouchForeignContainer(t *testing.T) {
	mutations := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			mutations++
		}
		fmt.Fprintln(w, `{"Id":"foreign","Config":{"Labels":{}},"State":{"Running":true}}`)
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	w := workloadFixture()
	w.DesiredState = "deleted"
	if _, err := d.Apply(context.Background(), w); err == nil {
		t.Fatal("expected ownership rejection")
	}
	if mutations != 0 {
		t.Fatal("foreign container was modified")
	}
}

func TestDockerFailureIsNotAbsence(t *testing.T) {
	for _, status := range []int{401, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "unavailable", status) }))
			defer server.Close()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
			w := workloadFixture()
			w.DesiredState = "deleted"
			if _, err := d.Apply(context.Background(), w); err == nil {
				t.Fatal("engine error must not become successful deletion")
			}
		})
	}
}
