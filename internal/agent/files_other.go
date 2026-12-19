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
func writeVolume(context.Context, *os.File, io.Writer) error {
	return errors.New("migration archives require Linux")
}
func importVolume(context.Context, *os.File, string) (*os.File, error) {
	return nil, errors.New("migration archives require Linux")
}
