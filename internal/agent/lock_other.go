//go:build !linux

package agent

import (
	"errors"
	"os"
)

// Lock 明确拒绝不支持的生产平台；协议单元测试仍可跨平台执行。
func Lock(string) (*os.File, error) { return nil, errors.New("DockerManager-Agent requires Linux") }
