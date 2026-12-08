//go:build linux

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMigrationImportReplayChecksActualVolume(t *testing.T) {
	ctx := context.Background()
	source := workloadFixture()
	target := source
	target.NodeID = strings.Repeat("c", 32)
	m := migrationTask{ID: strings.Repeat("d", 32), State: "IMPORTING", SourceNodeID: source.NodeID, TargetNodeID: target.NodeID, Source: source, Target: target}
	dataDir, root, state := t.TempDir(), t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "world"), []byte("saved game"), 0640); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "source.tar")
	if err := exportVolume(ctx, dataDir, archive); err != nil {
		t.Fatal(err)
	}
	var err error
	m.ArchiveSize, m.SHA256, err = archiveDigest(archive)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	mountpoint := filepath.Join(root, "volumes", "dm-"+target.ID, "_data")
	if err = os.MkdirAll(mountpoint, 0755); err != nil {
		t.Fatal(err)
	}
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/info":
			json.NewEncoder(out).Encode(map[string]any{"ID": "engine", "DockerRootDir": root})
		case "/volumes/dm-" + target.ID:
			json.NewEncoder(out).Encode(map[string]any{"Name": "dm-" + target.ID, "Driver": "local", "Scope": "local", "Mountpoint": mountpoint, "Labels": map[string]string{ownerLabel: target.ID, migrationLabel: m.ID}})
		case "/containers/dm-" + target.ID + "/json":
			json.NewEncoder(out).Encode(map[string]any{"Id": "container", "Config": map[string]any{"Labels": labelsFor(target)}, "HostConfig": map[string]int64{"Memory": 128 << 20, "MemorySwap": 128 << 20, "NanoCpus": 500_000_000}, "State": map[string]bool{"Running": false}})
		default:
			t.Errorf("unexpected Docker request %s %s", req.Method, req.URL)
			http.Error(out, "unexpected", 500)
		}
	}))
	defer engine.Close()
	var completed atomic.Int32
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/agent/migrations/" + m.ID + "/archive":
			offset, _ := strconv.Atoi(req.URL.Query().Get("offset"))
			json.NewEncoder(out).Encode(map[string]any{"offset": offset, "size": len(data), "data": data[offset:min(offset+archiveChunkBytes, len(data))]})
		case "/api/v1/agent/migrations/" + m.ID + "/complete":
			completed.Add(1)
			fmt.Fprint(out, `{}`)
		case "/api/v1/agent/migrations":
			json.NewEncoder(out).Encode([]migrationTask{m})
		default:
			t.Errorf("unexpected manager request %s", req.URL)
			http.Error(out, "unexpected", 500)
		}
	}))
	defer manager.Close()
	for _, step := range []string{"first", "replay", "rebuilt", "conflict"} {
		t.Run(step, func(t *testing.T) {
			if step == "rebuilt" {
				if err := os.Rename(mountpoint, mountpoint+".retained"); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(mountpoint, 0755); err != nil {
					t.Fatal(err)
				}
			}
			if step == "conflict" {
				if err := os.WriteFile(filepath.Join(mountpoint, "world"), []byte("other game"), 0640); err != nil {
					t.Fatal(err)
				}
			}
			// 每轮重建执行器，恢复不得依赖内存或独立的已导入标记。
			r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL, stateDir: state})
			if err != nil {
				t.Fatal(err)
			}
			r.nodeID, r.engineID = target.NodeID, "engine"
			err = r.executeMigration(ctx, m)
			content, readErr := os.ReadFile(filepath.Join(mountpoint, "world"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if step == "conflict" {
				if err == nil || string(content) != "other game" || completed.Load() != 3 {
					t.Fatalf("conflict overwritten or completed: %s %v %d", content, err, completed.Load())
				}
			} else if err != nil || string(content) != "saved game" {
				t.Fatalf("restore failed: %s %v", content, err)
			}
		})
	}
}

func TestMigrationExportWaitsForOrdinaryDelete(t *testing.T) {
	w := workloadFixture()
	w.DesiredState = "deleted"
	root, state := t.TempDir(), t.TempDir()
	mountpoint := filepath.Join(root, "volumes", "dm-"+w.ID, "_data")
	if err := os.MkdirAll(mountpoint, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mountpoint, "world"), []byte("saved"), 0600); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var deleted atomic.Bool
	var deletes, reads atomic.Int32
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/info":
			json.NewEncoder(out).Encode(map[string]string{"ID": "engine", "DockerRootDir": root})
		case "/containers/dm-" + w.ID + "/json":
			if deleted.Load() {
				http.Error(out, "missing", 404)
				return
			}
			json.NewEncoder(out).Encode(map[string]any{"Id": "container", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": false}})
		case "/containers/json":
			fmt.Fprint(out, `[]`)
		case "/containers/container":
			deletes.Add(1)
			close(entered)
			<-release
			deleted.Store(true)
			out.WriteHeader(204)
		case "/volumes/dm-" + w.ID:
			reads.Add(1)
			json.NewEncoder(out).Encode(map[string]any{"Name": "dm-" + w.ID, "Driver": "local", "Scope": "local", "Mountpoint": mountpoint, "Labels": map[string]string{ownerLabel: w.ID}})
		default:
			t.Errorf("unexpected %s", req.URL)
			http.Error(out, "unexpected", 500)
		}
	}))
	defer engine.Close()
	manager := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/report") {
			fmt.Fprint(out, `{}`)
		} else {
			json.NewEncoder(out).Encode(w)
		}
	}))
	defer manager.Close()
	r, err := NewRunner(manager.URL, strings.Repeat("t", 32), &Docker{client: engine.Client(), base: engine.URL, stateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	r.nodeID, r.engineID = w.NodeID, "engine"
	ordinary, migration := make(chan error, 1), make(chan error, 1)
	go func() { ordinary <- r.execute(context.Background(), w) }()
	<-entered
	go func() {
		migration <- r.exportMigration(context.Background(), migrationTask{Source: w}, filepath.Join(state, "export.tar"))
	}()
	select {
	case err := <-migration:
		close(release)
		t.Fatalf("export raced with delete: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	before := reads.Load()
	close(release)
	if err = <-ordinary; err != nil {
		t.Fatal(err)
	}
	if err = <-migration; err != nil {
		t.Fatal(err)
	}
	if before != 0 || deletes.Load() != 1 {
		t.Fatalf("expected serialized export and one DELETE: reads=%d deletes=%d", before, deletes.Load())
	}
}
