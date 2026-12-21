package agent

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

type backupTask struct {
	DiskMiB      int64
	ID           string
	WorkloadID   string
	NodeID       string
	Revision     uint64
	State        string
	Size         int64
	SHA256       string
	TargetSize   int64
	TargetSHA256 string
}

// 原子交换已经发生但尚未确认落盘时不能释放主控锁。重领同一任务后按卷内容确认。
var errUnconfirmedRestore = errors.New("restore requires confirmation")
var errBackupChanged = errors.New("backup workload changed")

func (r *Runner) backups(ctx context.Context) {
	for ctx.Err() == nil {
		if r.backupsEnabled.Load() {
			var tasks []backupTask
			if err := r.request(ctx, "GET", "/backups", nil, &tasks); err != nil {
				if ctx.Err() == nil {
					slog.Warn("backup poll failed", "error", err)
				}
			} else {
				for _, b := range tasks {
					if !idPattern.MatchString(b.ID) || !idPattern.MatchString(b.WorkloadID) || b.NodeID != r.nodeID || b.Revision == 0 || b.State != "SAVING" && b.State != "RESTORING" {
						slog.Error("invalid backup assignment")
						continue
					}
					op, cancel := context.WithTimeout(ctx, 2*time.Hour)
					size, hash, err := r.executeBackup(op, b)
					cancel()
					if ctx.Err() != nil {
						return
					}
					receipt := map[string]any{"state": b.State, "size": size, "sha256": hash}
					if err != nil {
						slog.Error("backup operation failed", "task", b.ID, "error", err)
						if errors.Is(err, errUnconfirmedRestore) {
							continue
						}
						switch {
						case errors.Is(err, errBackupChanged):
							receipt["error"] = "workload_changed"
						case b.State == "SAVING":
							receipt["error"] = "archive_failed"
						case errors.Is(err, errBackupVerification):
							receipt["error"] = "verification_failed"
						default:
							receipt["error"] = "restore_failed"
						}
					}
					if err = r.request(ctx, "POST", "/backups/"+b.ID+"/complete", receipt, nil); err != nil {
						slog.Warn("backup receipt unconfirmed", "task", b.ID, "error", err)
					}
				}
			}
		}
		if !wait(ctx, 2*time.Second) {
			return
		}
	}
}

var errBackupVerification = errors.New("backup verification failed")

func (r *Runner) stoppedVolume(ctx context.Context, b backupTask) (dockerVolume, error) {
	if err := r.checkEngine(ctx); err != nil {
		return dockerVolume{}, err
	}
	var w Workload
	if err := r.request(ctx, "GET", "/workloads/"+b.WorkloadID, nil, &w); err != nil {
		return dockerVolume{}, err
	}
	if w.ID != b.WorkloadID || w.NodeID != r.nodeID || w.Revision != b.Revision || w.ObservedRevision != b.Revision || w.DesiredState != "stopped" || w.ObservedState != "stopped" || w.Spec.BackupLimit < 1 || w.Spec.DiskMiB != b.DiskMiB {
		return dockerVolume{}, errBackupChanged
	}
	if err := validate(w); err != nil {
		return dockerVolume{}, err
	}
	c, err := r.docker.inspect(ctx, w)
	if err != nil {
		return dockerVolume{}, err
	}
	if c.State.Running || c.State.Paused || c.State.Restarting {
		return dockerVolume{}, errBackupChanged
	}
	if err = r.docker.recoverMutation(w, c, nil); err != nil {
		return dockerVolume{}, err
	}
	return r.docker.localVolume(ctx, w, nil)
}

func (r *Runner) executeBackup(ctx context.Context, b backupTask) (int64, string, error) {
	// 打开当前卷之前无法区分首次执行与目录已交换后的重领，不能提交失败回执。
	unavailable := func(err error) (int64, string, error) {
		if b.State == "RESTORING" {
			err = errors.Join(errUnconfirmedRestore, err)
		}
		return 0, "", err
	}
	unlock, err := r.lockControl(ctx, b.WorkloadID)
	if err != nil {
		return unavailable(err)
	}
	defer unlock()
	volume, err := r.stoppedVolume(ctx, b)
	if err != nil {
		return unavailable(err)
	}
	root, err := volumeRoot(volume.Mountpoint)
	if err != nil {
		return unavailable(err)
	}
	defer root.Close()
	current := func() error {
		var tasks []backupTask
		if err := r.request(ctx, "GET", "/backups", nil, &tasks); err != nil {
			return err
		}
		if len(tasks) != 1 || tasks[0] != b {
			return errBackupChanged
		}
		actual, err := r.stoppedVolume(ctx, b)
		if err != nil {
			return err
		}
		if actual.Mountpoint != volume.Mountpoint || actual.Labels[migrationLabel] != volume.Labels[migrationLabel] {
			return errBackupChanged
		}
		return checkVolumeRoot(root, actual.Mountpoint)
	}
	if err = os.MkdirAll(r.docker.stateDir, 0700); err != nil {
		return unavailable(err)
	}
	archive := filepath.Join(r.docker.stateDir, "backup-"+b.ID+".tar")
	defer func() {
		if e := os.Remove(archive); e != nil && !errors.Is(e, os.ErrNotExist) {
			slog.Warn("backup staging file retained", "error", e)
		}
	}()
	path := "/backups/" + b.ID
	if b.State == "SAVING" {
		if err = exportVolume(ctx, volume.Mountpoint, archive); err != nil {
			return 0, "", err
		}
		size, hash, err := archiveDigest(archive)
		if err != nil {
			return 0, "", err
		}
		if err = r.uploadArchive(ctx, path, archive, size); err != nil {
			return 0, "", err
		}
		n, sum, err := volumeDigest(ctx, root)
		if err != nil {
			return 0, "", err
		}
		if n != size || sum != hash {
			return 0, "", errBackupChanged
		}
		return size, hash, current()
	}
	download := func() error {
		return r.downloadArchive(ctx, path, archive, b.TargetSize, b.TargetSHA256)
	}
	if err = restoreBackup(ctx, root, archive, b, current, download); err != nil {
		return 0, "", err
	}
	return b.TargetSize, b.TargetSHA256, nil
}
