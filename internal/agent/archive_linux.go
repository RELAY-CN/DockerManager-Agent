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

// 归档只包含普通文件和目录，不复制链接、设备、套接字或容器外挂载。
func exportVolume(ctx context.Context, rootPath, destination string) error {
	root, err := volumeRoot(rootPath)
	if err != nil {
		return err
	}
	defer root.Close()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer output.Close()
	writer := tar.NewWriter(output)
	count := 0
	var total int64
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
				// 未完成上传不属于已提交的游戏数据，也不能阻塞整卷迁移。
				if strings.HasPrefix(entry.Name(), ".dm-upload-") {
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
			return nil
		}
		total += info.Size()
		if total > maxArchiveBytes-(int64(count)*1024) {
			return errors.New("migration archive exceeds 10 GiB")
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
		return nil
	}
	if err = walk(root, "."); err != nil {
		return err
	}
	if err = writer.Close(); err != nil {
		return err
	}
	return output.Sync()
}

func importVolume(ctx context.Context, mountpoint, archive string) error {
	// 重试先检查已有卷，避免为已完成的恢复再次分配一份暂存树。
	existing, err := volumeRoot(mountpoint)
	if err != nil {
		return err
	}
	names, err := existing.Readdirnames(1)
	existing.Close()
	if err != nil && err != io.EOF {
		return err
	}
	if len(names) != 0 {
		return errTargetVolumeNotEmpty
	}
	parent := filepath.Dir(mountpoint)
	stage, err := os.MkdirTemp(parent, ".dm-import-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage) // 仅清理本次创建于可信卷父目录中的私有暂存树。
	root, err := volumeRoot(stage)
	if err != nil {
		return err
	}
	defer root.Close()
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
	existing, err = volumeRoot(mountpoint)
	if err != nil {
		return err
	}
	names, err = existing.Readdirnames(1)
	existing.Close()
	if err != nil && err != io.EOF {
		return err
	}
	if len(names) != 0 {
		return errTargetVolumeNotEmpty
	}
	// EXCHANGE 无空窗替换空卷目录，崩溃时数据要么仍在暂存区，要么完整处于目标卷。
	fd, err := volumeRoot(parent)
	if err != nil {
		return err
	}
	defer fd.Close()
	a, _ := syscall.BytePtrFromString(filepath.Base(stage))
	b, _ := syscall.BytePtrFromString(filepath.Base(mountpoint))
	var number uintptr
	switch runtime.GOARCH {
	case "amd64":
		number = 316
	case "arm64":
		number = 276
	default:
		return errors.New("atomic volume restore unsupported on this architecture")
	}
	_, _, errno := syscall.Syscall6(number, fd.Fd(), uintptr(unsafe.Pointer(a)), fd.Fd(), uintptr(unsafe.Pointer(b)), 2, 0)
	if errno != 0 {
		return errno
	}
	return fd.Sync()
}

func setArchiveTime(file *os.File, h *tar.Header) error {
	// futimes 保留微秒；导出时也采用相同精度，避免恢复核验受文件系统精度影响。
	times := []syscall.Timeval{syscall.NsecToTimeval(h.ModTime.UnixNano()), syscall.NsecToTimeval(h.ModTime.UnixNano())}
	return syscall.Futimes(int(file.Fd()), times)
}
