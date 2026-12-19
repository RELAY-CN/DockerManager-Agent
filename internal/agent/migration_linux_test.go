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

func TestMigrationInfoFailureDoesNotCreateVolume(t *testing.T) {
	w := workloadFixture()
	engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
		case "/volumes/dm-" + w.ID:
			json.NewEncoder(out).Encode(map[string]any{"Labels": map[string]string{ownerLabel: w.ID}})
		case "/info":
			http.Error(out, "info unavailable", http.StatusNotFound)
		default:
			t.Errorf("unexpected Docker request %s %s", req.Method, req.URL)
			http.Error(out, "unexpected", 500)
		}
	}))
	defer engine.Close()
	r := Runner{docker: &Docker{client: engine.Client(), base: engine.URL}}
	err := r.importMigration(t.Context(), migrationTask{ID: strings.Repeat("d", 32), Target: w}, "")
	if !isStatus(err, http.StatusNotFound) || !strings.Contains(err.Error(), "info unavailable") {
		t.Fatalf("expected Docker info error, got %v", err)
	}
}

func TestMigrationImportReplayChecksActualVolume(t *testing.T) {
	ctx := context.Background()
	source := workloadFixture()
	target := source
	target.NodeID = strings.Repeat("c", 32)
	m := migrationTask{ID: strings.Repeat("d", 32), State: "IMPORTING", SourceNodeID: source.NodeID, TargetNodeID: target.NodeID, Source: source, Target: target}
	dataDir := t.TempDir()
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
	for _, step := range []string{
		"return-empty", "first", "replay", "rebuilt", "return-original", "return-previous",
		"foreign", "conflict", "return-conflict", "verify-error",
		"missing-after-pull", "replaced-after-pull", "directory-after-pull", "first-directory-after-pull",
		"first-directory-before-restore", "first-directory-after-restore", "first-label-after-restore", "first-directory-after-create",
	} {
		t.Run(step, func(t *testing.T) {
			root, state := t.TempDir(), t.TempDir()
			mountpoint := filepath.Join(root, "volumes", "dm-"+target.ID, "_data")
			if err := os.MkdirAll(mountpoint, 0755); err != nil {
				t.Fatal(err)
			}
			first := strings.HasPrefix(step, "first")
			if step != "return-empty" && !first {
				restoreTestVolume(t, mountpoint, archive)
			}
			labels := map[string]string{ownerLabel: target.ID, migrationLabel: m.ID}
			switch step {
			case "return-empty", "return-original", "return-conflict", "verify-error":
				delete(labels, migrationLabel)
			case "return-previous":
				labels[migrationLabel] = strings.Repeat("e", 32)
			case "foreign":
				labels[ownerLabel] = strings.Repeat("f", 32)
			}
			var volumeReads atomic.Int32
			var created atomic.Bool
			needsCreate := first || strings.HasSuffix(step, "-after-pull")
			var pulling atomic.Bool
			replaceDirectory := func() {
				if err := os.Rename(mountpoint, mountpoint+".original"); err != nil {
					t.Error(err)
				}
				if err := os.Mkdir(mountpoint, 0755); err != nil {
					t.Error(err)
				}
			}
			engine := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				switch strings.TrimPrefix(req.URL.Path, dockerAPI) {
				case "/info":
					json.NewEncoder(out).Encode(map[string]any{"ID": "engine", "DockerRootDir": root})
				case "/volumes/dm-" + target.ID:
					createdAt := "2026-12-10T00:00:00Z"
					read := volumeReads.Add(1)
					// Docker 20.10 的 local 驱动会在原子交换 _data 后更新 CreatedAt。
					if first && read > 1 {
						createdAt = "2026-12-10T00:00:01Z"
					}
					if read == 2 && step == "first-label-after-restore" {
						labels[migrationLabel] = strings.Repeat("e", 32)
					}
					if (read == 2 && step == "first-directory-after-restore") || (pulling.Load() && strings.HasSuffix(step, "directory-after-pull")) {
						// 同名、同标签、同一秒的替换卷也不能冒充刚恢复或核验过的卷。
						replaceDirectory()
					}
					if pulling.Load() {
						switch step {
						case "missing-after-pull":
							http.Error(out, "volume disappeared", 404)
							return
						case "replaced-after-pull":
							createdAt = "2026-12-11T00:00:00Z"
						}
					}
					json.NewEncoder(out).Encode(map[string]any{"Name": "dm-" + target.ID, "Driver": "local", "Scope": "local", "Mountpoint": mountpoint, "Labels": labels, "CreatedAt": createdAt})
				case "/containers/dm-" + target.ID + "/json":
					if step == "first-directory-before-restore" && volumeReads.Load() == 1 {
						replaceDirectory()
					}
					if needsCreate && !created.Load() {
						http.Error(out, "absent", 404)
						return
					}
					json.NewEncoder(out).Encode(map[string]any{"Id": "container", "Config": map[string]any{"Labels": labelsFor(target)}, "HostConfig": map[string]int64{"Memory": 128 << 20, "MemorySwap": 128 << 20, "NanoCpus": 500_000_000}, "State": map[string]bool{"Running": false}})
				case "/containers/json":
					fmt.Fprint(out, "[]")
				case "/images/" + target.Spec.Image + "/json":
					pulling.Store(true)
					json.NewEncoder(out).Encode(map[string]any{"RepoDigests": []string{target.Spec.Image}})
				case "/containers/create":
					var request struct {
						HostConfig struct {
							Mounts []struct{ VolumeOptions struct{ NoCopy bool } }
						}
					}
					if err := json.NewDecoder(req.Body).Decode(&request); err != nil || len(request.HostConfig.Mounts) != 1 || !request.HostConfig.Mounts[0].VolumeOptions.NoCopy {
						t.Error("image files could overwrite an empty restored volume")
					}
					created.Store(true)
					if step == "first-directory-after-create" {
						replaceDirectory()
					}
					fmt.Fprint(out, "{}")
				default:
					t.Errorf("unexpected Docker request %s %s", req.Method, req.URL)
					http.Error(out, "unexpected", 500)
				}
			}))
			defer engine.Close()
			before := completed.Load()
			if step == "rebuilt" {
				if err := os.Rename(mountpoint, mountpoint+".retained"); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(mountpoint, 0755); err != nil {
					t.Fatal(err)
				}
			}
			if step == "conflict" || step == "return-conflict" || step == "verify-error" {
				if err := os.WriteFile(filepath.Join(mountpoint, "world"), []byte("other game"), 0640); err != nil {
					t.Fatal(err)
				}
			}
			if step == "verify-error" {
				if err := os.Symlink("world", filepath.Join(mountpoint, "link")); err != nil {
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
			if step == "first-directory-before-restore" {
				if err == nil || !strings.Contains(err.Error(), "volume changed") || created.Load() || pulling.Load() || completed.Load() != before {
					t.Fatalf("accepted replacement before restore: %v", err)
				}
				for _, dir := range []string{mountpoint, mountpoint + ".original"} {
					if entries, readErr := os.ReadDir(dir); readErr != nil || len(entries) != 0 {
						t.Fatalf("changed directory %s: %v %v", dir, entries, readErr)
					}
				}
				return
			}
			afterCreate := step == "first-directory-after-create"
			if strings.HasSuffix(step, "-after-pull") || strings.HasSuffix(step, "-after-restore") || afterCreate {
				wantPull := strings.HasSuffix(step, "-after-pull") || afterCreate
				wantReads := int32(2)
				if first && wantPull {
					wantReads++
				}
				if err == nil || created.Load() != afterCreate || completed.Load() != before || volumeReads.Load() != wantReads || pulling.Load() != wantPull {
					t.Fatalf("unexpected handling of changed volume: %v, reads=%d, pulled=%t", err, volumeReads.Load(), pulling.Load())
				}
				if step == "missing-after-pull" && !isStatus(err, 404) || step != "missing-after-pull" && !strings.Contains(err.Error(), "restored volume changed") {
					t.Fatalf("unexpected volume error: %v", err)
				}
				if strings.Contains(step, "directory-") {
					content, readErr := os.ReadFile(filepath.Join(mountpoint+".original", "world"))
					if readErr != nil || string(content) != "saved game" {
						t.Fatalf("original data lost: %q %v", content, readErr)
					}
				}
				return
			}
			if step == "first" {
				if !created.Load() || volumeReads.Load() != 3 {
					t.Fatalf("target not created: %v", err)
				}
			} else if step == "rebuilt" {
				original, readErr := os.ReadFile(filepath.Join(mountpoint+".retained", "world"))
				if readErr != nil || string(original) != "saved game" || volumeReads.Load() != 2 || created.Load() {
					t.Fatalf("unexpected rebuilt volume: %q, %v, reads=%d", original, readErr, volumeReads.Load())
				}
			} else if count := volumeReads.Load(); count != 1 {
				t.Fatalf("expected one volume snapshot for labels and mountpoint, got %d", count)
			}
			if step == "return-empty" {
				entries, readErr := os.ReadDir(mountpoint)
				if err == nil || !strings.Contains(err.Error(), "retained data does not match") || readErr != nil || len(entries) != 0 || completed.Load() != before {
					t.Fatalf("empty retained volume changed or accepted: %v %v %v", entries, readErr, err)
				}
				return
			}
			content, readErr := os.ReadFile(filepath.Join(mountpoint, "world"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if step == "verify-error" {
				_, statErr := os.Stat(filepath.Join(state, "migration-"+m.ID+".tar.verify"))
				if err == nil || !strings.Contains(err.Error(), "verify target volume") || !os.IsNotExist(statErr) || string(content) != "other game" || completed.Load() != before {
					t.Fatalf("verification did not fail cleanly: %v, temporary archive: %v", err, statErr)
				}
			} else if step == "foreign" {
				if err == nil || string(content) != "saved game" || completed.Load() != before {
					t.Fatalf("foreign volume accepted or changed: %s %v", content, err)
				}
			} else if step == "conflict" || step == "return-conflict" {
				if err == nil || !strings.Contains(err.Error(), "retained data does not match") || string(content) != "other game" || completed.Load() != before {
					t.Fatalf("conflict overwritten or completed: %s %v %d", content, err, completed.Load())
				}
			} else if err != nil || string(content) != "saved game" || completed.Load() != before+1 {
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
