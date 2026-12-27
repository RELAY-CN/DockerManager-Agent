//go:build !linux

package agent

import (
	"context"
	"errors"
	"io"
	"os"
)

func volumeFiles(context.Context, string, FileRequest) (FileResult, error) {
	return FileResult{}, errors.New("secure volume operations require Linux")
}
func volumeRoot(string) (*os.File, error) {
	return nil, errors.New("migration archives require Linux")
}
func quotaReady(string, int64) error             { return errors.New("project quotas require Linux") }
func enforceProject(*os.File, int64, bool) error { return errors.New("project quotas require Linux") }
func writeVolume(context.Context, *os.File, io.Writer, bool) error {
	return errors.New("migration archives require Linux")
}
func importVolume(context.Context, *os.File, string, int64) (*os.File, error) {
	return nil, errors.New("migration archives require Linux")
}
func restoreBackup(context.Context, *os.File, string, backupTask, func() error, func() error) error {
	return errors.New("atomic restore requires Linux")
}
