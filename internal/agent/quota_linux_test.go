package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestProjectQuota(t *testing.T) {
	base := os.Getenv("DM_TEST_QUOTA_ROOT")
	if base == "" {
		t.Skip("requires dedicated ext4 prjquota filesystem")
	}
	parent, err := os.MkdirTemp(base, "dm-quota-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(parent)
	if err = quotaReady(parent, 32); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(parent, "_data")
	if err = os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	check := func(limit int64, init bool) error {
		f, e := volumeRoot(root)
		if e != nil {
			return e
		}
		defer f.Close()
		return enforceProject(f, limit, init)
	}
	if err = check(4, false); err == nil {
		t.Fatal("adopted unverified existing directory")
	}
	if err = check(4, true); err != nil {
		t.Fatal(err)
	}
	if err = check(3, true); err == nil {
		t.Fatal("changed an existing quota")
	}
	if err = check(4, false); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(root, "world")
	if err = os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(nested, "region")
	if err = os.WriteFile(data, make([]byte, 2<<20), 0600); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "snapshot.tar")
	if err = exportVolume(context.Background(), root, archive); err != nil {
		t.Fatal(err)
	}
	b := backupTask{ID: strings.Repeat("b", 32), DiskMiB: 4}
	b.TargetSize, b.TargetSHA256, err = archiveDigest(archive)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(data, make([]byte, 5<<20), 0600); !errors.Is(err, syscall.EDQUOT) {
		t.Fatalf("expected EDQUOT, got %v", err)
	}
	f, err := volumeRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b.Size, b.SHA256, err = volumeDigest(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	ready := func() error { return nil }
	if err = restoreBackup(context.Background(), f, archive, b, ready, ready); err != nil {
		t.Fatal(err)
	}
	if err = check(4, false); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(nested, "second"), make([]byte, 3<<20), 0600); !errors.Is(err, syscall.EDQUOT) {
		t.Fatalf("restore lost quota: %v", err)
	}
}
