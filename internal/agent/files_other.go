//go:build !linux

package agent

import (
	"context"
	"errors"
	"io"
)

func volumeFiles(context.Context, string, FileRequest) (FileResult, error) {
	return FileResult{}, errors.New("secure volume operations require Linux")
}
func writeVolume(context.Context, string, io.Writer) error {
	return errors.New("migration archives require Linux")
}
func importVolume(context.Context, string, string) error {
	return errors.New("migration archives require Linux")
}
