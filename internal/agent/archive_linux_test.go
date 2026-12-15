//go:build linux

package agent

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArchiveRoundTripAndIsolation(t *testing.T) {
	ctx := context.Background()
	source := t.TempDir()
	target := t.TempDir()
	archive := filepath.Join(t.TempDir(), "data.tar")
	if err := os.Mkdir(filepath.Join(source, "world"), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "world", "data"), []byte("game-state"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := exportVolume(ctx, source, archive); err != nil {
		t.Fatal(err)
	}
	if err := importVolume(ctx, target, archive); err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(filepath.Join(target, "world", "data"))
	if err != nil || string(bytes) != "game-state" {
		t.Fatal(string(bytes), err)
	}
	verification := archive + ".verify"
	if err := exportVolume(ctx, target, verification); err != nil {
		t.Fatal(err)
	}
	size, hash, err := archiveDigest(archive)
	if err != nil {
		t.Fatal(err)
	}
	actual, actualHash, err := archiveDigest(verification)
	if err != nil || size != actual || hash != actualHash {
		t.Fatal("restored archive differs", size, actual, hash, actualHash, err)
	}
	if err := importVolume(ctx, target, archive); err == nil {
		t.Fatal("must not overwrite nonempty volume")
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(source, "link")); err != nil {
		t.Fatal(err)
	}
	if err := exportVolume(ctx, source, archive+".link"); err == nil {
		t.Fatal("must reject symbolic links")
	}
	if _, err := os.Stat(archive + ".link"); !os.IsNotExist(err) {
		t.Fatalf("partial archive left after failed export: %v", err)
	}
	for _, name := range []string{"../escaped", "/etc/escape", "dir/../escape"} {
		f, err := os.Create(archive + ".bad")
		if err != nil {
			t.Fatal(err)
		}
		w := tar.NewWriter(f)
		if err = w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0600, ModTime: time.Now()}); err != nil {
			t.Fatal(err)
		}
		w.Close()
		f.Close()
		if err := importVolume(ctx, t.TempDir(), archive+".bad"); err == nil {
			t.Fatal("accepted traversal", name)
		}
	}
}

func TestArchiveLimitIncludesTarPadding(t *testing.T) {
	size := archiveCounter(maxArchiveBytes - 512)
	if n, err := size.Write(make([]byte, 512)); err != nil || n != 512 {
		t.Fatalf("last block rejected: %d %v", n, err)
	}
	if n, err := size.Write([]byte{0}); err == nil || n != 0 || int64(size) != maxArchiveBytes {
		t.Fatalf("archive limit exceeded: %d %v %d", n, err, size)
	}
}

func TestArchiveExcludesInterruptedUpload(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "config"), []byte("original"), 0644); err != nil {
		t.Fatal(err)
	}
	data := []byte("replacement")
	if _, err := volumeFiles(ctx, root, FileRequest{Operation: "write", Path: "config", Data: data[:3], Total: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "data.tar")
	if err := exportVolume(ctx, root, archive); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	if err := importVolume(ctx, target, archive); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(target, "config"))
	if err != nil || string(content) != "original" {
		t.Fatal(string(content), err)
	}
	entries, err := os.ReadDir(target)
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary upload was exported", entries, err)
	}
}
