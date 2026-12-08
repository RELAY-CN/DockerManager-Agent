//go:build linux

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"runtime"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// openDirectory 逐级打开目录句柄，拒绝符号链接；随后操作不再重新解析主机路径。
func openDirectory(root *os.File, name string) (*os.File, error) {
	var rootStat syscall.Stat_t
	if err := syscall.Fstat(int(root.Fd()), &rootStat); err != nil {
		return nil, err
	}
	fd, err := syscall.Dup(int(root.Fd()))
	if err != nil {
		return nil, err
	}
	if name != "." {
		for _, part := range strings.Split(name, "/") {
			next, openErr := syscall.Openat(fd, part, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
			syscall.Close(fd)
			if openErr != nil {
				return nil, openErr
			}
			var stat syscall.Stat_t
			if err := syscall.Fstat(next, &stat); err != nil || stat.Dev != rootStat.Dev {
				syscall.Close(next)
				return nil, errors.New("cross-device directory access is forbidden")
			}
			fd = next
		}
	}
	return os.NewFile(uintptr(fd), name), nil
}

func openRegular(parent *os.File, name string, flags int) (*os.File, error) {
	file, err := openEntry(parent, name, flags)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, errors.New("only regular files are supported")
	}
	return file, nil
}

func openEntry(parent *os.File, name string, flags int) (*os.File, error) {
	fd, err := syscall.Openat(int(parent.Fd()), name, flags|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), name)
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		file.Close()
		return nil, err
	}
	if (stat.Mode&syscall.S_IFMT != syscall.S_IFREG && stat.Mode&syscall.S_IFMT != syscall.S_IFDIR) || (stat.Mode&syscall.S_IFMT == syscall.S_IFREG && stat.Nlink != 1) {
		file.Close()
		return nil, errors.New("only regular files with one link are supported")
	}
	var parentStat syscall.Stat_t
	if err := syscall.Fstat(int(parent.Fd()), &parentStat); err != nil || stat.Dev != parentStat.Dev {
		file.Close()
		return nil, errors.New("cross-device file access is forbidden")
	}
	return file, nil
}

func volumeFiles(ctx context.Context, mountpoint string, request FileRequest) (FileResult, error) {
	var result FileResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	fd, err := syscall.Open(mountpoint, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return result, err
	}
	root := os.NewFile(uintptr(fd), mountpoint)
	defer root.Close()
	if request.Operation == "list" {
		dir, err := openDirectory(root, request.Path)
		if err != nil {
			return result, err
		}
		defer dir.Close()
		entries, err := dir.ReadDir(1001)
		if err != nil && err != io.EOF {
			return result, err
		}
		if len(entries) > 1000 {
			return result, errors.New("directory exceeds 1000 entries")
		}
		result.Entries = []FileEntry{}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".dm-upload-") {
				continue
			}
			file, err := openEntry(dir, entry.Name(), syscall.O_RDONLY)
			if err != nil {
				continue
			}
			info, err := file.Stat()
			file.Close()
			if err != nil {
				return result, err
			}
			if !info.IsDir() && !info.Mode().IsRegular() {
				continue
			}
			if stat, ok := info.Sys().(*syscall.Stat_t); ok && info.Mode().IsRegular() && stat.Nlink != 1 {
				continue
			}
			result.Entries = append(result.Entries, FileEntry{entry.Name(), info.Size(), info.Mode().IsRegular(), info.ModTime().UTC().Format(time.RFC3339Nano)})
		}
		return result, nil
	}
	if request.Path == "." {
		return result, errors.New("operation cannot replace the data root")
	}
	parent, err := openDirectory(root, path.Dir(request.Path))
	if err != nil {
		return result, err
	}
	defer parent.Close()
	name := path.Base(request.Path)
	switch request.Operation {
	case "read":
		file, err := openRegular(parent, name, syscall.O_RDONLY)
		if err != nil {
			return result, err
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil {
			return result, err
		}
		if info.Size() > maxFileSize || request.Offset > info.Size() {
			return result, errors.New("file size or offset exceeds limit")
		}
		stat := info.Sys().(*syscall.Stat_t)
		result.Version = fmt.Sprintf("%d:%d:%d:%d:%d", stat.Dev, stat.Ino, info.Size(), stat.Mtim.Nano(), stat.Ctim.Nano())
		if request.Version != "" && request.Version != result.Version {
			return result, errors.New("file changed during download")
		}
		result.Data = make([]byte, min(int64(fileChunkSize), info.Size()-request.Offset))
		n, err := file.ReadAt(result.Data, request.Offset)
		if err != nil && err != io.EOF {
			return result, err
		}
		result.Data, result.Size = result.Data[:n], info.Size()
		result.EOF = request.Offset+int64(n) >= info.Size()
		return result, nil
	case "mkdir":
		if err := syscall.Mkdirat(int(parent.Fd()), name, 0755); err != nil {
			return result, err
		}
		dir, err := openDirectory(parent, name)
		if err != nil {
			return result, err
		}
		defer dir.Close()
		var stat syscall.Stat_t
		if err := syscall.Fstat(int(parent.Fd()), &stat); err != nil {
			return result, err
		}
		if err := dir.Chown(int(stat.Uid), int(stat.Gid)); err != nil {
			return result, err
		}
		return result, dir.Chmod(0755)
	case "delete":
		// unlinkat 不跟随最终链接；只删除单个普通文件或空目录，拒绝递归删除。
		file, err := openEntry(parent, name, syscall.O_RDONLY)
		if err != nil {
			return result, err
		}
		info, statErr := file.Stat()
		file.Close()
		if statErr != nil {
			return result, statErr
		}
		if info.IsDir() {
			pointer, ptrErr := syscall.BytePtrFromString(name)
			if ptrErr != nil {
				return result, ptrErr
			}
			_, _, errno := syscall.Syscall(syscall.SYS_UNLINKAT, parent.Fd(), uintptr(unsafe.Pointer(pointer)), 0x200)
			if errno != 0 {
				return result, errno
			}
			return result, parent.Sync()
		}
		return result, syscall.Unlinkat(int(parent.Fd()), name)
	case "rename":
		if request.Target == "" || request.Target == "." {
			return result, errors.New("rename requires a target file")
		}
		targetDir, err := openDirectory(root, path.Dir(request.Target))
		if err != nil {
			return result, err
		}
		defer targetDir.Close()
		return result, renameNoReplace(parent, name, targetDir, path.Base(request.Target))
	case "write":
		return result, writeFileChunk(ctx, parent, name, request)
	default:
		return result, errors.New("unsupported file operation")
	}
}

// renameat2 的 NOREPLACE 保证并发下也不会覆盖用户已有文件，路径解析仍以目录句柄为界。
func renameNoReplace(source *os.File, name string, target *os.File, dest string) error {
	var number uintptr
	switch runtime.GOARCH {
	case "amd64":
		number = 316
	case "arm64":
		number = 276
	default:
		return errors.New("atomic rename is unsupported on this architecture")
	}
	a, err := syscall.BytePtrFromString(name)
	if err != nil {
		return err
	}
	b, err := syscall.BytePtrFromString(dest)
	if err != nil {
		return err
	}
	_, _, errno := syscall.Syscall6(number, source.Fd(), uintptr(unsafe.Pointer(a)), target.Fd(), uintptr(unsafe.Pointer(b)), 1, 0)
	if errno != 0 {
		return errno
	}
	if err := source.Sync(); err != nil {
		return err
	}
	return target.Sync()
}

func writeFileChunk(ctx context.Context, parent *os.File, name string, r FileRequest) error {
	digest, err := hex.DecodeString(r.SHA256)
	if err != nil || len(digest) != sha256.Size || r.Offset+int64(len(r.Data)) > r.Total {
		return errors.New("invalid upload digest or range")
	}
	// 所有临时块都留在目标目录，最后一次 rename 保证旧文件不会因中断而被截断。
	key := sha256.Sum256([]byte(name))
	temporary := fmt.Sprintf(".dm-upload-%x", key[:16])
	flags := syscall.O_RDWR
	if r.Offset == 0 {
		if err := prepareUpload(parent); err != nil {
			return err
		}
		flags |= syscall.O_CREAT | syscall.O_EXCL
	}
	file, err := openRegular(parent, temporary, flags)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if r.Offset == 0 {
		if err := file.Truncate(0); err != nil {
			return err
		}
	} else if info.Size() != r.Offset {
		return errors.New("upload offset does not match stored bytes")
	}
	if _, err = file.WriteAt(r.Data, r.Offset); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if r.Offset+int64(len(r.Data)) != r.Total {
		return nil
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	if _, err = io.Copy(hash, io.LimitReader(file, maxFileSize+1)); err != nil {
		return err
	}
	if hex.EncodeToString(hash.Sum(nil)) != r.SHA256 {
		return errors.New("upload checksum mismatch; original file retained")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	// 保留既有属主/权限，新文件默认可被游戏进程读取。
	existing, openErr := openRegular(parent, name, syscall.O_RDONLY)
	if openErr == nil {
		var stat syscall.Stat_t
		err = syscall.Fstat(int(existing.Fd()), &stat)
		existing.Close()
		if err != nil {
			return err
		}
		if err = file.Chown(int(stat.Uid), int(stat.Gid)); err != nil {
			return err
		}
		if err = file.Chmod(os.FileMode(stat.Mode & 0777)); err != nil {
			return err
		}
	} else if errors.Is(openErr, syscall.ENOENT) {
		var stat syscall.Stat_t
		if err := syscall.Fstat(int(parent.Fd()), &stat); err != nil {
			return err
		}
		if err := file.Chown(int(stat.Uid), int(stat.Gid)); err != nil {
			return err
		}
		if err = file.Chmod(0644); err != nil {
			return err
		}
	} else {
		return openErr
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = syscall.Renameat(int(parent.Fd()), temporary, int(parent.Fd()), name); err != nil {
		return err
	}
	return parent.Sync()
}

// 同目录至多四个未完成上传；后续上传回收超过两分钟未续传的保留暂存文件。
func prepareUpload(parent *os.File) error {
	entries, err := parent.ReadDir(1001)
	if err != nil && err != io.EOF {
		return err
	}
	if len(entries) > 1000 {
		return errors.New("directory exceeds 1000 entries")
	}
	active := 0
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), ".dm-upload-") {
			continue
		}
		file, err := openRegular(parent, entry.Name(), syscall.O_RDONLY)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		file.Close()
		if err != nil {
			return err
		}
		if time.Since(info.ModTime()) >= 2*time.Minute {
			if err := syscall.Unlinkat(int(parent.Fd()), entry.Name()); err != nil {
				return err
			}
		} else {
			active++
		}
	}
	if active >= 4 {
		return errors.New("directory has four active uploads; retry after they expire")
	}
	return nil
}
