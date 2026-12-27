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
		var old *os.File
		if n == b.Size && sum == b.SHA256 {
			if _, e := os.Lstat(stage); !errors.Is(e, os.ErrNotExist) {
				return errors.Join(errUnconfirmedRestore, e)
			}
		}
		if n != b.Size || sum != b.SHA256 {
			old, err = volumeRoot(stage)
			if err != nil {
				return errors.Join(errUnconfirmedRestore, err)
			}
			defer old.Close()
			size, hash, e := volumeDigest(ctx, old)
			if e != nil || size != b.Size || hash != b.SHA256 {
				return errors.Join(errUnconfirmedRestore, e)
			}
		} else if e := download(); e != nil {
			return errors.Join(errBackupVerification, e)
		}
		if e := errors.Join(current(), checkVolumeRoot(parent, parent.Name()), checkVolumeRoot(original, original.Name()), parent.Sync()); e != nil {
			return errors.Join(errUnconfirmedRestore, e)
		}
		if old != nil {
			if e := checkVolumeRoot(old, stage); e != nil {
				return errors.Join(errUnconfirmedRestore, e)
			}
		}
		return nil
	}
	if n != b.Size || sum != b.SHA256 {
		if _, e := os.Lstat(stage); !errors.Is(e, os.ErrNotExist) {
			return errors.Join(errUnconfirmedRestore, errBackupChanged, e)
		}
		return errBackupChanged
	}
	// 下载中断不应留下空树。下载期间若有同名目录出现，留到重领时再核验。
	_, err = os.Lstat(stage)
	created := errors.Is(err, os.ErrNotExist)
	if created {
		if err = download(); err != nil {
			return errors.Join(errBackupVerification, err)
		}
		if err = os.Mkdir(stage, 0700); err != nil {
			if errors.Is(err, os.ErrExist) {
				return errors.Join(errUnconfirmedRestore, err)
			}
			return err
		}
	} else if err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	root, err := volumeRoot(stage)
	if err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	defer root.Close()
	defer func() {
		if err == nil || errors.Is(err, errUnconfirmedRestore) {
			return
		}
		if checkVolumeRoot(root, original.Name()) == nil && checkVolumeRoot(original, stage) == nil {
			err = errors.Join(errUnconfirmedRestore, err)
			return
		}
		// 只有本次新建、尚未交换且身份仍可确认的目录可以清理。
		if !created {
			err = errors.Join(errUnconfirmedRestore, err)
		} else if e := checkVolumeRoot(root, stage); e != nil {
			err = errors.Join(errUnconfirmedRestore, err, e)
		} else if e := os.RemoveAll(stage); e != nil {
			err = errors.Join(errUnconfirmedRestore, err, e)
		}
	}()
	if err = enforceProject(root, b.DiskMiB, created); err != nil {
		return err
	}
	if created {
		if err = extractArchive(ctx, root, archive); err != nil {
			return err
		}
	}
	n, sum, err = digestVolumeTree(ctx, root, !created)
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
		return err
	}
	if err = errors.Join(checkVolumeRoot(original, stage), checkVolumeRoot(root, original.Name())); err != nil {
		return errors.Join(errUnconfirmedRestore, err)
	}
	return nil
}
