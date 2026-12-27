//go:build linux

package agent

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

const maxArchiveEntries = 100000

func volumeRoot(name string) (*os.File, error) {
	fd, err := syscall.Open(name, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

// 导出和保留卷核验共用同一字节序列，只包含普通文件和目录。
func writeVolume(ctx context.Context, root *os.File, output io.Writer, resume bool) error {
	writer := tar.NewWriter(output)
	count := 0
	var walk func(*os.File, string) error
	walk = func(file *os.File, name string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		count++
		if count > maxArchiveEntries {
			return errors.New("migration exceeds 100000 entries")
		}
		info, err := file.Stat()
		if err != nil {
			return err
		}
		stat := info.Sys().(*syscall.Stat_t)
		if resume && info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
			return errors.New("unexpected special mode in restore staging")
		}
		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = name
		header.Mode = int64(info.Mode().Perm())
		header.Uid, header.Gid = int(stat.Uid), int(stat.Gid)
		header.ModTime = header.ModTime.Truncate(time.Microsecond)
		header.AccessTime, header.ChangeTime = time.Time{}, time.Time{}
		// 固定格式与顺序允许恢复后重新归档核对字节摘要。
		header.Format = tar.FormatPAX
		if err = writer.WriteHeader(header); err != nil {
			return err
		}
		if info.IsDir() {
			entries, err := file.ReadDir(maxArchiveEntries + 1)
			if err != nil && err != io.EOF {
				return err
			}
			if len(entries) > maxArchiveEntries {
				return errors.New("migration directory too large")
			}
			sortArchiveEntries(entries)
			for _, entry := range entries {
				// 普通卷忽略未完成上传，解包得到的暂存树不应有任何额外条目。
				if !resume && strings.HasPrefix(entry.Name(), ".dm-upload-") {
					continue
				}
				if _, err = filePath(entry.Name()); err != nil {
					return fmt.Errorf("unsupported archive entry %q", entry.Name())
				}
				child, err := openEntry(file, entry.Name(), syscall.O_RDONLY)
				if err != nil {
					return fmt.Errorf("archive %s: %w", entry.Name(), err)
				}
				err = walk(child, path.Join(name, entry.Name()))
				child.Close()
				if err != nil {
					return err
				}
			}
			if resume {
				return file.Sync()
			}
			return nil
		}
		if _, err = io.CopyN(writer, file, info.Size()); err != nil {
			return err
		}
		after, err := file.Stat()
		if err != nil {
			return err
		}
		afterStat := after.Sys().(*syscall.Stat_t)
		if after.Size() != info.Size() || afterStat.Mtim != stat.Mtim || afterStat.Ctim != stat.Ctim {
			return errors.New("source changed during export")
		}
		// 中断可能早于解包落盘；复用时按文件、子目录、父目录的顺序补齐同步。
		if resume {
			return file.Sync()
		}
		return nil
	}
	if err := walk(root, "."); err != nil {
		return err
	}
	return writer.Close()
}

func checkEmptyVolume(target *os.File) error {
	if err := checkVolumeRoot(target, target.Name()); err != nil {
		return err
	}
	names, err := target.Readdirnames(1)
	if err != nil && err != io.EOF {
		return err
	}
	// 交换前要复查，非空卷也要从头归档核验，不能跳过刚读到的条目。
	if _, err = target.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if len(names) != 0 {
		return errTargetVolumeNotEmpty
	}
	return nil
}

// 成功时把暂存目录的句柄交给调用方，交换后仍能核对实际恢复的目录。
func importVolume(ctx context.Context, target *os.File, archive string, diskMiB int64) (*os.File, error) {
	// 重试先检查已有卷，避免为已完成的恢复再次分配一份暂存树。
	if err := checkEmptyVolume(target); err != nil {
		return nil, err
	}
	parent, err := volumeRoot(filepath.Dir(target.Name()))
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	stage, err := os.MkdirTemp(parent.Name(), ".dm-import-")
	if err != nil {
		return nil, err
	}
	root, err := volumeRoot(stage)
	if err != nil {
		return nil, errors.Join(err, os.Remove(stage))
	}
	if err = enforceProject(root, diskMiB, true); err == nil {
		err = extractArchive(ctx, root, archive)
	}
	if err == nil {
		err = checkVolumeRoot(root, stage)
	}
	if err == nil {
		err = exchangeEmptyVolume(parent, stage, target)
	}
	if err != nil {
		// 只递归清理自己的暂存树。交换后同步失败时，stage 已指向原卷。
		defer root.Close()
		if changed := checkVolumeRoot(root, stage); changed != nil {
			return nil, fmt.Errorf("preserved directory %s: %w", stage, errors.Join(err, changed))
		}
		if cleanupErr := os.RemoveAll(stage); cleanupErr != nil {
			return nil, errors.Join(err, cleanupErr)
		}
		return nil, err
	}
	// 交换后 stage 指向原卷，只允许移除空目录，不能递归清理并发写入的数据。
	if err = checkVolumeRoot(target, stage); err != nil {
		root.Close()
		return nil, fmt.Errorf("preserved directory %s: %w", stage, err)
	}
	if err = os.Remove(stage); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func extractArchive(ctx context.Context, root *os.File, archive string) error {
	input, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer input.Close()
	reader := tar.NewReader(io.LimitReader(input, maxArchiveBytes+1))
	type directoryMode struct {
		name     string
		uid, gid int
		mode     os.FileMode
		header   *tar.Header
	}
	directories := []directoryMode{}
	seen := map[string]bool{}
	var total int64
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		header, e := reader.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return e
		}
		name, e := filePath(header.Name)
		if e != nil {
			return e
		}
		if seen[name] || len(seen) >= maxArchiveEntries || header.Size < 0 || header.Uid < 0 || header.Gid < 0 || int64(header.Uid) > 1<<31-1 || int64(header.Gid) > 1<<31-1 {
			return errors.New("invalid archive metadata")
		}
		seen[name] = true
		total += header.Size
		if total > maxArchiveBytes {
			return errors.New("archive exceeds limit")
		}
		if header.Typeflag != tar.TypeDir && header.Typeflag != tar.TypeReg {
			return errors.New("archive contains unsupported file type")
		}
		mode := os.FileMode(header.Mode) & 0777
		if name == "." {
			if header.Typeflag != tar.TypeDir {
				return errors.New("archive root must be directory")
			}
			directories = append(directories, directoryMode{name, header.Uid, header.Gid, mode, header})
			continue
		}
		dir, e := openDirectory(root, path.Dir(name))
		if e != nil {
			return e
		}
		if header.Typeflag == tar.TypeDir {
			e = syscall.Mkdirat(int(dir.Fd()), path.Base(name), 0700)
			directories = append(directories, directoryMode{name, header.Uid, header.Gid, mode, header})
		} else {
			var file *os.File
			file, e = openRegular(dir, path.Base(name), syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY)
			if e == nil {
				_, e = io.CopyN(file, reader, header.Size)
				if e == nil {
					e = file.Chown(header.Uid, header.Gid)
				}
				if e == nil {
					e = file.Chmod(mode)
				}
				if e == nil {
					e = setArchiveTime(file, header)
				}
				if e == nil {
					e = file.Sync()
				}
				file.Close()
			}
		}
		dir.Close()
		if e != nil {
			return e
		}
	}
	if !seen["."] {
		return errors.New("archive has no root directory")
	}
	for i := len(directories) - 1; i >= 0; i-- {
		entry := directories[i]
		dir, e := openDirectory(root, entry.name)
		if e != nil {
			return e
		}
		e = dir.Chown(entry.uid, entry.gid)
		if e == nil {
			e = dir.Chmod(entry.mode)
		}
		if e == nil {
			e = setArchiveTime(dir, entry.header)
		}
		if e == nil {
			e = dir.Sync()
		}
		dir.Close()
		if e != nil {
			return e
		}
	}
	return nil
}

func exchangeEmptyVolume(parent *os.File, stage string, target *os.File) error {
	if err := checkEmptyVolume(target); err != nil {
		return err
	}
	return exchangeVolume(parent, stage, target)
}

func exchangeVolume(parent *os.File, stage string, target *os.File) error {
	// EXCHANGE 无空窗替换目录，崩溃时数据要么仍在暂存区，要么完整处于目标卷。
	a, _ := syscall.BytePtrFromString(filepath.Base(stage))
	b, _ := syscall.BytePtrFromString(filepath.Base(target.Name()))
	var number uintptr
	switch runtime.GOARCH {
	case "amd64":
		number = 316
	case "arm64":
		number = 276
	default:
		return errors.New("atomic volume restore unsupported on this architecture")
	}
	_, _, errno := syscall.Syscall6(number, parent.Fd(), uintptr(unsafe.Pointer(a)), parent.Fd(), uintptr(unsafe.Pointer(b)), 2, 0)
	if errno != 0 {
		return errno
	}
	// 在清理原空目录和查询 Docker 之前，先确保持久化目录交换。
	return parent.Sync()
}

func setArchiveTime(file *os.File, h *tar.Header) error {
	// futimes 保留微秒；导出时也采用相同精度，避免恢复核验受文件系统精度影响。
	times := []syscall.Timeval{syscall.NsecToTimeval(h.ModTime.UnixNano()), syscall.NsecToTimeval(h.ModTime.UnixNano())}
	return syscall.Futimes(int(file.Fd()), times)
}
