package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBackupAtomicRestore(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	root := filepath.Join(parent, "_data")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "level.dat")
	archive := filepath.Join(parent, "old.tar")
	b := backupTask{ID: strings.Repeat("b", 32)}
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(name, want string) {
		t.Helper()
		got, e := os.ReadFile(name)
		if e != nil || string(got) != want {
			t.Fatalf("%s = %q %v", name, got, e)
		}
	}
	write("old")
	if e := exportVolume(ctx, root, archive); e != nil {
		t.Fatal(e)
	}
	var err error
	b.TargetSize, b.TargetSHA256, err = archiveDigest(archive)
	if err != nil {
		t.Fatal(err)
	}
	write("new")
	download := func() error { return nil }
	run := func(guard func() error) error {
		f, e := volumeRoot(root)
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		return restoreBackup(ctx, f, archive, b, guard, download)
	}
	yes := func() error { return nil }
	if err = run(yes); err == nil {
		t.Fatal("overwrote changed source")
	}
	check(file, "new")
	original, e := volumeRoot(root)
	if e != nil {
		t.Fatal(e)
	}
	defer original.Close()
	b.Size, b.SHA256, err = volumeDigest(ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	want := b.TargetSHA256
	b.TargetSHA256 = strings.Repeat("0", 64)
	if err = run(yes); err == nil {
		t.Fatal("accepted damaged archive")
	}
	check(file, "new")
	b.TargetSHA256 = want
	if err = run(func() error { return context.Canceled }); err == nil {
		t.Fatal("ignored guard")
	}
	check(file, "new")
	if err = run(yes); err != nil {
		t.Fatal(err)
	}
	check(file, "old")
	rollback := filepath.Join(parent, ".dm-rollback-"+b.ID)
	if err = checkVolumeRoot(original, rollback); err != nil {
		t.Fatal(err)
	}
	check(filepath.Join(rollback, "level.dat"), "new")
	download = func() error { t.Fatal("downloaded an already restored archive"); return context.Canceled }
	if err = run(yes); err != nil {
		t.Fatal("receipt replay", err)
	}
	write("different")
	if err = run(yes); !errors.Is(err, errUnconfirmedRestore) {
		t.Fatal("replayed restore onto changed data")
	}
	check(file, "different")
	check(filepath.Join(rollback, "level.dat"), "new")
}
