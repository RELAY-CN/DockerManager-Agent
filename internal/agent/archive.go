package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"sort"
)

var errTargetVolumeNotEmpty = errors.New("target volume is not empty; retained data requires reconciliation")
var errVolumeChanged = errors.New("restored volume changed")

// 持有原目录句柄可防止 inode 被复用，Lstat 也会拒绝指回原目录的符号链接。
func checkVolumeRoot(root *os.File, mountpoint string) error {
	expected, err := root.Stat()
	if err != nil {
		return err
	}
	actual, err := os.Lstat(mountpoint)
	if err != nil {
		return err
	}
	if !os.SameFile(expected, actual) {
		return errVolumeChanged
	}
	return nil
}

func sortArchiveEntries(entries []os.DirEntry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
}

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
	var size archiveCounter
	err = writeVolume(ctx, root, io.MultiWriter(&size, output), false)
	if err == nil {
		err = output.Sync()
	}
	if err = errors.Join(err, output.Close()); err != nil {
		return errors.Join(err, os.Remove(destination))
	}
	return nil
}

// 连同 tar 头与填充一起计数，导出超限时必须在删除源容器前失败。
type archiveCounter int64

func (size *archiveCounter) Write(p []byte) (int, error) {
	if int64(*size)+int64(len(p)) > maxArchiveBytes {
		return 0, errors.New("migration exceeds 10 GiB archive limit")
	}
	*size += archiveCounter(len(p))
	return len(p), nil
}
