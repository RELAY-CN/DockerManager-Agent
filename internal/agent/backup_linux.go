package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
)

func restoreBackup(ctx context.Context, original *os.File, archive string, b backupTask, current, download func() error) (err error) {
	parent, err := volumeRoot(filepath.Dir(original.Name()))
	if err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	defer parent.Close()
	stage := filepath.Join(parent.Name(), ".dm-rollback-"+b.ID)
	n, sum, err := volumeDigest(ctx, original)
	if err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	if n == b.TargetSize && sum == b.TargetSHA256 {
		// 在交换之后丢回执的情况下，必须同时证实原卷仍在。相同内容无需交换。
		if n != b.Size || sum != b.SHA256 {
			old, e := volumeRoot(stage)
			if e != nil {
				return errors.Join(errUnconfirmedRestore, e)
			}
			defer old.Close()
			size, hash, e := volumeDigest(ctx, old)
			if e != nil || size != b.Size || hash != b.SHA256 {
				return errors.Join(errUnconfirmedRestore, e)
			}
		} else if e := download(); e != nil {
			return errors.Join(errBackupVerification, e)
		}
		if e := errors.Join(current(), parent.Sync()); e != nil {
			return errors.Join(errUnconfirmedRestore, e)
		}
		return nil
	}
	if n != b.Size || sum != b.SHA256 {
		if _, e := os.Lstat(stage); !errors.Is(e, os.ErrNotExist) {
			return errors.Join(errUnconfirmedRestore, errBackupChanged, e)
		}
		return errBackupChanged
	}
	// 交换后的回执重试只依赖本地双卷证据，避免网络故障把已完成的切换误报为失败。
	if err = download(); err != nil {
		return errors.Join(errBackupVerification, err)
	}
	// 固定名称防止进程中断后覆盖已有回退目录。未知目录留给管理员核查。
	if err = os.Mkdir(stage, 0700); err != nil {
		return err
	}
	root, err := volumeRoot(stage)
	if err != nil {
		return errors.Join(err, os.Remove(stage))
	}
	defer root.Close()
	exchanged := false
	defer func() {
		if !exchanged && err != nil {
			if e := checkVolumeRoot(root, stage); e != nil {
				err = errors.Join(err, e)
				return
			}
			err = errors.Join(err, os.RemoveAll(stage))
		}
	}()
	if err = enforceProject(root, b.DiskMiB, true); err != nil {
		return err
	}
	if err = extractArchive(ctx, root, archive); err != nil {
		return err
	}
	n, sum, err = volumeDigest(ctx, root)
	if err != nil || n != b.TargetSize || sum != b.TargetSHA256 {
		return errors.Join(errBackupVerification, err)
	}
	n, sum, err = volumeDigest(ctx, original)
	if err != nil || n != b.Size || sum != b.SHA256 {
		return errors.Join(errBackupChanged, err)
	}
	if err = current(); err != nil {
		return err
	}
	if err = errors.Join(ctx.Err(), checkVolumeRoot(parent, parent.Name()), checkVolumeRoot(root, stage), checkVolumeRoot(original, original.Name())); err != nil {
		return err
	}
	if err = exchangeVolume(parent, stage, original); err != nil {
		if checkVolumeRoot(root, stage) != nil {
			return errors.Join(errUnconfirmedRestore, err)
		}
		return err
	}
	exchanged = true
	if err = errors.Join(checkVolumeRoot(original, stage), checkVolumeRoot(root, original.Name())); err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	return nil
}
