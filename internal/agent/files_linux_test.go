//go:build linux

package agent

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestVolumeFilesAtomicChunksAndIsolation(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(root, "config"), []byte("original"), 0644); err != nil {
		t.Fatal(err)
	}
	content := []byte("new-content")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	request := FileRequest{Operation: "write", Path: "config", Total: int64(len(content)), SHA256: digest, Data: content[:3]}
	if _, err := volumeFiles(ctx, root, request); err != nil {
		t.Fatal(err)
	}
	old, _ := os.ReadFile(filepath.Join(root, "config"))
	if string(old) != "original" {
		t.Fatal("partial upload replaced original")
	}
	request.Offset, request.Data = 3, content[3:]
	if _, err := volumeFiles(ctx, root, request); err != nil {
		t.Fatal(err)
	}
	got, err := volumeFiles(ctx, root, FileRequest{Operation: "read", Path: "config"})
	if err != nil || string(got.Data) != string(content) {
		t.Fatalf("read: %+v %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(outside, "secret"), filepath.Join(root, "hard")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"link/secret", "hard"} {
		if _, err := volumeFiles(ctx, root, FileRequest{Operation: "read", Path: name}); err == nil {
			t.Fatalf("read escaped through %s", name)
		}
	}
	for _, name := range []string{"../secret", "/etc/passwd", "a/../secret", "a\\b", "a//b", ".dm-upload-x"} {
		if _, err := filePath(name); err == nil {
			t.Fatalf("accepted %s", name)
		}
	}
	if _, err := volumeFiles(ctx, root, FileRequest{Operation: "rename", Path: "config", Target: "renamed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := volumeFiles(ctx, root, FileRequest{Operation: "delete", Path: "renamed"}); err != nil {
		t.Fatal(err)
	}
}

func TestAbandonedUploadsAreBoundedAndReclaimed(t *testing.T) {
	root := t.TempDir()
	data := []byte("upload")
	request := FileRequest{Operation: "write", Total: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Data: data[:2]}
	for i := 0; i < 4; i++ {
		request.Path = fmt.Sprint(i)
		if _, err := volumeFiles(context.Background(), root, request); err != nil {
			t.Fatal(err)
		}
	}
	request.Path = "fifth"
	if _, err := volumeFiles(context.Background(), root, request); err == nil {
		t.Fatal("accepted unbounded unfinished uploads")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := os.Chtimes(filepath.Join(root, entry.Name()), time.Now().Add(-3*time.Minute), time.Now().Add(-3*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := volumeFiles(context.Background(), root, request); err != nil {
		t.Fatal(err)
	}
	entries, err = os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatal(entries, err)
	}
}
