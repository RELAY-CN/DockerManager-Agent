//go:build linux

package agent

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

// Linux UAPI linux/quota.h、linux/fs.h。仅支持两种已发布的 64 位架构。
const (
	quotactlFD     = 443
	getQuota       = 0x800007<<8 | 2 // PRJQUOTA
	setQuota       = 0x800008<<8 | 2
	fsGetXAttr     = 0x801c581f
	fsSetXAttr     = 0x401c5820
	projectInherit = 0x200
	ext4Magic      = 0xef53
)

type projectAttr struct {
	Flags, Extent, Extents, Project, CowExtent uint32
	Pad                                        [8]byte
}

type diskQuota struct {
	Hard, Soft, Space, InodeHard, InodeSoft, Inodes, BlockTime, InodeTime uint64
	Valid                                                                 uint32
}

func quotaCall(f *os.File, op uintptr, project uint32, q *diskQuota) error {
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		return errors.New("unsupported quota architecture")
	}
	_, _, errno := syscall.Syscall6(quotactlFD, f.Fd(), op, uintptr(project), uintptr(unsafe.Pointer(q)), 0, 0)
	if errno != 0 {
		return fmt.Errorf("project quota: %w", errno)
	}
	return nil
}

func projectCall(f *os.File, op uintptr, attr *projectAttr) error {
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), op, uintptr(unsafe.Pointer(attr)))
	if errno != 0 {
		return fmt.Errorf("project attribute: %w", errno)
	}
	return nil
}

func quotaReady(dir string, capacity int64) error {
	root, err := volumeRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	var stat syscall.Statfs_t
	if err = syscall.Fstatfs(int(root.Fd()), &stat); err != nil {
		return err
	}
	if stat.Type != ext4Magic || stat.Flags&1 != 0 || capacity <= 0 || uint64(capacity) > stat.Blocks*uint64(stat.Bsize)>>20 {
		return errors.New("quota requires an ext4 volume filesystem with sufficient capacity")
	}
	// 带 CAP_SYS_RESOURCE 的进程可以越过硬限额，面板上传和解包也必须被内核拦截。
	const capSysResource = 24
	bound, _, errno := syscall.Syscall(syscall.SYS_PRCTL, syscall.PR_CAPBSET_READ, capSysResource, 0)
	if errno != 0 || bound != 0 {
		return errors.New("remove CAP_SYS_RESOURCE from agent bounding set")
	}
	// Q_GETQUOTA 成功不代表当前进程有权配置项目限额。
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return err
	}
	const capSysAdmin = 21
	_, effective, _ := strings.Cut(string(status), "CapEff:")
	raw, _, _ := strings.Cut(effective, "\n")
	caps, err := strconv.ParseUint(strings.TrimSpace(raw), 16, 64)
	if err != nil || caps&(1<<capSysAdmin) == 0 {
		return errors.New("project quotas require CAP_SYS_ADMIN")
	}
	if err = quotaCall(root, getQuota, 0, &diskQuota{}); err != nil {
		return err
	}
	// ext4 可只记账而不强制限制，必须确认承载实际卷的挂载启用了 prjquota。
	fdInfo, err := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", root.Fd()))
	if err != nil {
		return err
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(fdInfo), "\n") {
		if !strings.HasPrefix(line, "mnt_id:") {
			continue
		}
		id := strings.TrimSpace(strings.TrimPrefix(line, "mnt_id:"))
		for _, m := range strings.Split(string(mounts), "\n") {
			if strings.HasPrefix(m, id+" ") && strings.Contains(m, " - ext4 ") && strings.Contains(","+m[strings.LastIndexByte(m, ' ')+1:]+",", ",prjquota,") {
				return nil
			}
		}
	}
	return errors.New("volume filesystem requires prjquota enforcement")
}

var quotaMu sync.Mutex

func enforceProject(root *os.File, limit int64, initialize bool) error {
	if limit == 0 {
		return nil
	}
	if limit < 0 || limit > 16_777_216 {
		return errors.New("invalid volume quota")
	}
	quotaMu.Lock()
	defer quotaMu.Unlock()
	var attr projectAttr
	if err := projectCall(root, fsGetXAttr, &attr); err != nil {
		return err
	}
	blocks := uint64(limit) * 1024
	if attr.Project == 0 && initialize {
		if err := checkEmptyVolume(root); err != nil {
			return err
		}
		var stat syscall.Statfs_t
		if err := syscall.Fstatfs(int(root.Fd()), &stat); err != nil {
			return err
		}
		if stat.Type != ext4Magic {
			return errors.New("project quotas require ext4")
		}
		// 独占高位项目号段。已设置限制或已有用量的项目永不复用，包括迁移源和恢复前原卷。
		var buf [4]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return err
		}
		attr.Project = binary.LittleEndian.Uint32(buf[:])&0x3fffffff | 0x40000000
		var used diskQuota
		if err := quotaCall(root, getQuota, attr.Project, &used); err != nil {
			return err
		}
		if used.Hard|used.Soft|used.Space|used.Inodes|used.InodeHard|used.InodeSoft != 0 {
			return errors.New("quota project already allocated")
		}
		q := diskQuota{Hard: blocks, Soft: blocks, Valid: 1} // QIF_BLIMITS
		if err := quotaCall(root, setQuota, attr.Project, &q); err != nil {
			return err
		}
		attr.Flags |= projectInherit
		if err := projectCall(root, fsSetXAttr, &attr); err != nil {
			return err
		}
		if err := root.Sync(); err != nil {
			return err
		}
		if err := projectCall(root, fsGetXAttr, &attr); err != nil {
			return err
		}
	}
	if attr.Project&0xc0000000 != 0x40000000 || attr.Flags&projectInherit == 0 {
		return errors.New("missing inherited volume quota")
	}
	var actual diskQuota
	if err := quotaCall(root, getQuota, attr.Project, &actual); err != nil {
		return err
	}
	if actual.Hard != blocks || actual.Soft != blocks {
		return errors.New("volume quota does not match reservation")
	}
	return nil
}
