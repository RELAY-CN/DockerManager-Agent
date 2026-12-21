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
	return Workload{ID: strings.Repeat("a", 32), NodeID: strings.Repeat("b", 32), Revision: 1, DesiredState: "running", Spec: Spec{Name: "server", Image: "registry.example.com:5000/game@sha256:" + strings.Repeat("a", 64), CPUMillis: 500, MemoryMiB: 128, DataPath: "/data", Ports: []Port{{ContainerPort: 25565, Protocol: "udp", HostPort: 25000}}}}
}

func TestQuotaCheckDoesNotStopOnDockerReadFailure(t *testing.T) {
	for _, endpoint := range []string{"/volumes/", "/info"} {
		t.Run(endpoint, func(t *testing.T) {
			w := workloadFixture()
			w.Spec.DiskMiB = 64
			engine := &fakeEngine{exists: true, running: true, labels: labelsFor(w), volume: true, volumeLabels: map[string]string{ownerLabel: w.ID}}
			handler := engine.handler(t)
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if strings.HasPrefix(req.URL.Path, dockerAPI+endpoint) {
					http.Error(out, "engine busy", http.StatusServiceUnavailable)
					return
				}
				handler(out, req)
			}))
			defer server.Close()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir(), diskMiB: 64}
			if state, err := d.Apply(t.Context(), w); state != "" || !isStatus(err, http.StatusServiceUnavailable) {
				t.Fatalf("expected Docker read error, got %q %v", state, err)
			}
			if !engine.running || len(engine.stopTimeouts) != 0 {
				t.Fatal("Docker read failure interrupted the running game")
			}
		})
	}
}

func TestRunningWorkloadStopsWhenQuotaIsLost(t *testing.T) {
	w := workloadFixture()
	w.Spec.DiskMiB = 64
	engine := &fakeEngine{exists: true, running: true, labels: labelsFor(w), volume: true, volumeLabels: map[string]string{ownerLabel: w.ID}}
	handler := engine.handler(t)
	server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case dockerAPI + "/volumes/dm-" + w.ID:
			json.NewEncoder(out).Encode(dockerVolume{Name: "dm-" + w.ID, Driver: "local", Scope: "local", Mountpoint: "/docker/volumes/dm-" + w.ID + "/_data", Labels: engine.volumeLabels})
		case dockerAPI + "/info":
			fmt.Fprintln(out, `{"DockerRootDir":"/docker"}`)
		default:
			handler(out, req)
		}
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	for range 2 {
		if _, err := d.Apply(t.Context(), w); err == nil || !strings.Contains(err.Error(), "disk quota unavailable") {
			t.Fatalf("expected quota error, got %v", err)
		}
	}
	if engine.running || len(engine.stopTimeouts) != 1 || engine.starts != 0 {
		t.Fatal("expected one protective stop and no restart", engine.stopTimeouts, engine.starts)
	}
}

func TestMissingContainerRequiresPinnedImageBeforePull(t *testing.T) {
	engine := &fakeEngine{}
	handler := engine.handler(t)
	server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" || strings.Contains(req.URL.Path, "/images/") {
			t.Errorf("unexpected Docker request %s %s", req.Method, req.URL)
			http.Error(out, "unexpected", 500)
			return
		}
		handler(out, req)
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	w := workloadFixture()
	for _, image := range []string{"alpine", "alpine:3.21", "game@sha256:short", "game@sha256:" + strings.Repeat("A", 64), "game@tag@sha256:" + strings.Repeat("b", 64)} {
		w.Spec.Image = image
		if state, err := d.Apply(t.Context(), w); err == nil || !strings.Contains(err.Error(), "digest") || state != "" {
			t.Errorf("expected digest rejection for %s, got %s %v", image, state, err)
		}
	}
}

func TestLegacyImageKeepsExistingContainerPowerControl(t *testing.T) {
	w := workloadFixture()
	w.Spec.Image = "alpine:3.21"
	engine := &fakeEngine{exists: true, running: true, labels: labelsFor(w)}
	server := httptest.NewServer(engine.handler(t))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	for _, want := range []string{"running", "stopped", "running"} {
		w.DesiredState = want
		if state, err := d.Apply(t.Context(), w); err != nil || state != want {
			t.Fatalf("legacy container: want %s, got %s %v", want, state, err)
		}
		w.Revision++
	}
	if engine.starts != 1 || len(engine.stopTimeouts) != 1 {
		t.Fatal("unexpected power actions", engine.starts, engine.stopTimeouts)
	}
}

func TestMigrationChecksImageBeforeArchiveOrVolumeAccess(t *testing.T) {
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.URL.Path != dockerAPI+"/info" {
			t.Errorf("unexpected Docker request %s", req.URL)
		}
		fmt.Fprint(out, `{"ID":"stable"}`)
	}))
	defer engine.Close()
	r := Runner{engineID: "stable", docker: &Docker{client: engine.Client(), base: engine.URL, stateDir: t.TempDir()}}
	w := workloadFixture()
	m := migrationTask{ID: strings.Repeat("d", 32), Source: w, Target: w, SourceNodeID: w.NodeID, TargetNodeID: strings.Repeat("c", 32)}
	m.Target.NodeID = m.TargetNodeID
	for _, stage := range []string{"EXPORTING", "IMPORTING"} {
		r.nodeID = m.SourceNodeID
		if stage == "IMPORTING" {
			r.nodeID = m.TargetNodeID
		}
		m.State = stage
		m.Source.Spec.Image, m.Target.Spec.Image = "alpine:3.21", "alpine:3.21"
		if err := r.executeMigration(t.Context(), m); err == nil || !strings.Contains(err.Error(), "digest") {
			t.Errorf("%s did not reject mutable image: %v", stage, err)
		}
		m.Source.Spec.Image, m.Target.Spec.Image = w.Spec.Image, "other@sha256:"+strings.Repeat("c", 64)
		if err := r.executeMigration(t.Context(), m); err == nil || !strings.Contains(err.Error(), "image mismatch") {
			t.Errorf("%s did not reject changed image: %v", stage, err)
		}
	}
}

func TestDockerReplayKeepsOneContainerAndVolume(t *testing.T) {
	w := workloadFixture()
	w.Spec.Ports = append(w.Spec.Ports, Port{ContainerPort: 11111, Protocol: "tcp", HostPort: 11111})
	var bindings map[string][]map[string]string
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
			json.NewEncoder(rw).Encode(map[string]any{"Id": "container-id", "HostConfig": map[string]int64{"Memory": 128 * 1024 * 1024, "MemorySwap": 128 * 1024 * 1024, "NanoCpus": 500_000_000}, "Config": map[string]any{"Labels": labels}, "State": map[string]any{"Running": running}, "NetworkSettings": map[string]any{"Ports": bindings}})
		case path == "/images/create":
			if r.URL.Query().Get("fromImage") != w.Spec.Image {
				t.Error("pull lost the approved image digest")
			}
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
				Image      string
				Labels     map[string]string
				HostConfig struct {
					Memory      int64
					NanoCPUs    int64
					Privileged  bool
					Binds       []string
					CapDrop     []string
					SecurityOpt []string
					PidsLimit   int64
					Ulimits     []struct {
						Name       string
						Soft, Hard int64
					}
					LogConfig struct {
						Type   string
						Config map[string]string
					}
					Mounts       []struct{ VolumeOptions *struct{ NoCopy bool } }
					PortBindings map[string][]map[string]string
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			labels = body.Labels
			cfg := body.HostConfig
			if body.Image != w.Spec.Image || cfg.PidsLimit != 512 || strings.Join(cfg.CapDrop, ",") != "ALL" || strings.Join(cfg.SecurityOpt, ",") != "no-new-privileges:true" {
				t.Error("image or container protections changed")
			}
			if len(cfg.Ulimits) != 1 || cfg.Ulimits[0].Name != "nofile" || cfg.Ulimits[0].Soft != 65536 || cfg.Ulimits[0].Hard != 65536 {
				t.Errorf("unexpected open file limits: %v", cfg.Ulimits)
			}
			logs := cfg.LogConfig.Config
			if cfg.LogConfig.Type != "json-file" || logs["mode"] != "non-blocking" || logs["max-buffer-size"] != "1m" || logs["max-size"] != "10m" || logs["max-file"] != "3" {
				t.Errorf("unexpected logging policy: %v", cfg.LogConfig)
			}
			if len(cfg.Mounts) != 1 || cfg.Mounts[0].VolumeOptions != nil {
				t.Error("ordinary creation must retain image volume initialization")
			}
			bindings = cfg.PortBindings
			for key, host := range map[string]string{"25565/udp": "25000", "11111/tcp": "11111"} {
				if b := bindings[key]; len(b) != 1 || b[0]["HostPort"] != host || b[0]["HostIp"] != "0.0.0.0" {
					t.Errorf("wrong binding for %s: %v", key, b)
				}
			}
			bindings["8080/tcp"] = nil // 镜像声明但未发布的端口。
			if cfg.Memory != 128*1024*1024 || cfg.NanoCPUs != 500_000_000 || cfg.Privileged || len(cfg.Binds) != 0 {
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
