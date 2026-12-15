package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"sort"
)

var errTargetVolumeNotEmpty = errors.New("target volume is not empty; retained data requires reconciliation")

func sortArchiveEntries(entries []os.DirEntry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
}

func exportVolume(ctx context.Context, rootPath, destination string) error {
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	var size archiveCounter
	err = writeVolume(ctx, rootPath, io.MultiWriter(&size, output))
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
