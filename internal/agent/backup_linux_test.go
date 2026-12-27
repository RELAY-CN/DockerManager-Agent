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
	rollback := filepath.Join(parent, ".dm-rollback-"+b.ID)
	download := func() error {
		if _, err := os.Lstat(rollback); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected staging during download: %v", err)
		}
		return nil
	}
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
	if err = checkVolumeRoot(original, rollback); err != nil {
		t.Fatal(err)
	}
	check(filepath.Join(rollback, "level.dat"), "new")
	download = func() error { t.Fatal("downloaded an already restored archive"); return context.Canceled }
	if err = run(yes); err != nil {
		t.Fatal("receipt replay", err)
	}
	if err = run(func() error { return os.Rename(rollback, rollback+"-saved") }); !errors.Is(err, errUnconfirmedRestore) {
		t.Fatal("confirmed a missing rollback directory", err)
	}
	if err = os.Rename(rollback+"-saved", rollback); err != nil {
		t.Fatal(err)
	}
	write("different")
	if err = run(yes); !errors.Is(err, errUnconfirmedRestore) {
		t.Fatal("replayed restore onto changed data")
	}
	check(file, "different")
	check(filepath.Join(rollback, "level.dat"), "new")
}

func TestBackupRestoreRetainsOriginalAfterExchangeError(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	rootPath := filepath.Join(parent, "_data")
	if err := os.Mkdir(rootPath, 0700); err != nil {
		t.Fatal(err)
	}
	filePath := filepath.Join(rootPath, "level.dat")
	if err := os.WriteFile(filePath, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "old.tar")
	if err := exportVolume(ctx, rootPath, archive); err != nil {
		t.Fatal(err)
	}
	b := backupTask{ID: strings.Repeat("c", 32)}
	var err error
	b.TargetSize, b.TargetSHA256, err = archiveDigest(archive)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filePath, []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	original, err := volumeRoot(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	b.Size, b.SHA256, err = volumeDigest(ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(parent, ".dm-rollback-"+b.ID)
	if err = os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	staged, err := volumeRoot(stage)
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	if err = extractArchive(ctx, staged, archive); err != nil {
		t.Fatal(err)
	}
	err = restoreBackup(ctx, original, archive, b, func() error {
		return os.Rename(rootPath, rootPath+"-moved")
	}, func() error { return nil })
	if err == nil || !errors.Is(err, errUnconfirmedRestore) {
		t.Fatalf("expected retained unconfirmed restore, got %v", err)
	}
	if err = checkVolumeRoot(original, rootPath+"-moved"); err != nil {
		t.Fatalf("original volume was removed: %v", err)
	}
	if err = checkVolumeRoot(staged, stage); err != nil {
		t.Fatalf("verified staging was removed: %v", err)
	}
	for path, want := range map[string]string{filepath.Join(rootPath+"-moved", "level.dat"): "new", filepath.Join(stage, "level.dat"): "old"} {
		data, readErr := os.ReadFile(path)
		if readErr != nil || string(data) != want {
			t.Fatalf("expected %q at %s, got %q: %v", want, path, data, readErr)
		}
	}
}

func TestBackupResumeStaging(t *testing.T) {
	for _, name := range []string{"complete", "incomplete", "empty", "canceled", "replaced", "symlink", "untracked", "special-mode", "unverified-quota"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			parent := t.TempDir()
			root := filepath.Join(parent, "_data")
			if err := os.Mkdir(root, 0700); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(root, "level.dat")
			if err := os.WriteFile(file, []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			archive := filepath.Join(parent, "old.tar")
			if err := exportVolume(ctx, root, archive); err != nil {
				t.Fatal(err)
			}
			b := backupTask{ID: strings.Repeat("b", 32)}
			var err error
			b.TargetSize, b.TargetSHA256, err = archiveDigest(archive)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(file, []byte("new"), 0600); err != nil {
				t.Fatal(err)
			}
			original, err := volumeRoot(root)
			if err != nil {
				t.Fatal(err)
			}
			defer original.Close()
			b.Size, b.SHA256, err = volumeDigest(ctx, original)
			if err != nil {
				t.Fatal(err)
			}
			stage := filepath.Join(parent, ".dm-rollback-"+b.ID)
			stagedPath := stage
			if name == "symlink" {
				stagedPath = filepath.Join(parent, "foreign")
			}
			if err = os.Mkdir(stagedPath, 0700); err != nil {
				t.Fatal(err)
			}
			staged, err := volumeRoot(stagedPath)
			if err != nil {
				t.Fatal(err)
			}
			defer staged.Close()
			if name != "empty" {
				if err = extractArchive(ctx, staged, archive); err != nil {
					t.Fatal(err)
				}
			}
			if name == "incomplete" {
				if err = os.WriteFile(filepath.Join(stage, "level.dat"), []byte("partial"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if name == "untracked" {
				info, err := staged.Stat()
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(filepath.Join(stage, ".dm-upload-extra"), []byte("foreign"), 0600); err != nil {
					t.Fatal(err)
				}
				if err = os.Chtimes(stage, info.ModTime(), info.ModTime()); err != nil {
					t.Fatal(err)
				}
			}
			if name == "unverified-quota" {
				b.DiskMiB = 4
			}
			if name == "special-mode" {
				if err = staged.Chmod(0700 | os.ModeSetgid); err != nil {
					t.Fatal(err)
				}
			}
			if name == "symlink" {
				if err = os.Symlink(stagedPath, stage); err != nil {
					t.Fatal(err)
				}
			}
			guard := func() error {
				if name == "canceled" {
					return context.Canceled
				}
				if name == "replaced" {
					stagedPath = stage + "-retained"
					if err := os.Rename(stage, stagedPath); err != nil {
						t.Fatal(err)
					}
					if err := os.Mkdir(stage, 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(stage, "level.dat"), []byte("foreign"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				return nil
			}
			downloads := 0
			err = restoreBackup(ctx, original, archive, b, guard, func() error { downloads++; return nil })
			want := "new"
			if name == "complete" {
				if err != nil {
					t.Fatal("resume complete staging:", err)
				}
				want = "old"
				if err = checkVolumeRoot(original, stage); err != nil {
					t.Fatal("original directory not retained:", err)
				}
				if err = checkVolumeRoot(staged, root); err != nil {
					t.Fatal("verified staging was not restored:", err)
				}
			} else {
				if !errors.Is(err, errUnconfirmedRestore) {
					t.Fatalf("expected retained lock, got %v", err)
				}
				if err = checkVolumeRoot(original, root); err != nil {
					t.Fatal("original directory changed:", err)
				}
				if err = checkVolumeRoot(staged, stagedPath); err != nil {
					t.Fatal("existing staging was removed:", err)
				}
			}
			if data, err := os.ReadFile(file); err != nil || string(data) != want {
				t.Fatalf("expected original content %q, got %q: %v", want, data, err)
			}
			if downloads != 0 {
				t.Fatalf("existing staging triggered %d downloads", downloads)
			}
			if name == "replaced" {
				if data, err := os.ReadFile(filepath.Join(stage, "level.dat")); err != nil || string(data) != "foreign" {
					t.Fatalf("replacement directory changed: %q %v", data, err)
				}
			}
		})
	}
}
