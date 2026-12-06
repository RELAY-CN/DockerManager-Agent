package agent

import (
	"fmt"
	"os"
	"syscall"
)

// Lock 以文件描述符持有单机互斥，进程退出自动释放，不占用容器端口。
func Lock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("Agent lock: %w", err)
	}
	return file, nil
}
