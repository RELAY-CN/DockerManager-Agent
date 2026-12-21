//go:build linux

package agent

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func importTestVolume(t *testing.T, mountpoint, archive string) (*os.File, error) {
	t.Helper()
	target, err := volumeRoot(mountpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	return importVolume(t.Context(), target, archive, 0)
}

func restoreTestVolume(t *testing.T, mountpoint, archive string) {
	t.Helper()
	root, err := importTestVolume(t, mountpoint, archive)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	restored, err := root.Stat()
	if err != nil {
		t.Fatal(err)
	}
	actual, err := os.Lstat(mountpoint)
	if err != nil || !os.SameFile(restored, actual) {
		t.Fatalf("restored directory does not match mountpoint: %v", err)
	}
}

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
	restoreTestVolume(t, target, archive)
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
	if _, err := importTestVolume(t, target, archive); err == nil {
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
		if _, err := importTestVolume(t, t.TempDir(), archive+".bad"); err == nil {
			t.Fatal("accepted traversal", name)
		}
	}
}

func TestArchiveExchangeRequiresOriginalEmptyDirectoryAndSync(t *testing.T) {
	parent := t.TempDir()
	mountpoint := filepath.Join(parent, "_data")
	stage := filepath.Join(parent, "stage")
	for _, path := range []string{mountpoint, stage} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	target, err := volumeRoot(mountpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err = checkEmptyVolume(target); err != nil {
		t.Fatal(err)
	}
	// O_PATH 可以作为 renameat2 的目录参数，但 fsync 会失败，能区分交换和落盘。
	const oPath = 0x200000
	fd, err := syscall.Open(parent, oPath|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	dir := os.NewFile(uintptr(fd), parent)
	defer dir.Close()
	if err = os.Rename(mountpoint, mountpoint+".original"); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(mountpoint, 0700); err != nil {
		t.Fatal(err)
	}
	if err = exchangeEmptyVolume(dir, stage, target); !errors.Is(err, errVolumeChanged) {
		t.Fatalf("replaced directory reached exchange: %v", err)
	}
	if err = os.Rename(mountpoint, mountpoint+".other"); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(mountpoint+".original", mountpoint); err != nil {
		t.Fatal(err)
	}
	if err = exchangeEmptyVolume(dir, stage, target); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("expected directory sync failure after exchange, got %v", err)
	}
	if err = checkVolumeRoot(target, stage); err != nil {
		t.Fatalf("original directory lost after sync failure: %v", err)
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
	restoreTestVolume(t, target, archive)
	content, err := os.ReadFile(filepath.Join(target, "config"))
	if err != nil || string(content) != "original" {
		t.Fatal(string(content), err)
	}
	entries, err := os.ReadDir(target)
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary upload was exported", entries, err)
	}
}
