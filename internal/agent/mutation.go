package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

type pendingMutation struct {
	Action string
}

func (d *Docker) marker(id string) string { return filepath.Join(d.stateDir, id+".json") }

func (d *Docker) syncState() error {
	if runtime.GOOS == "windows" {
		return nil
	} // 运行节点是 Linux；Windows 仅运行协议单测。
	dir, err := os.Open(d.stateDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (d *Docker) clearMutation(id string) error {
	if err := os.Remove(d.marker(id)); err != nil {
		return err
	}
	return d.syncState()
}

// recoverMutation 以实际结果恢复未收到响应的变更；未知结果不能被 404 当成删除成功。
func (d *Docker) recoverMutation(w Workload, container inspection, inspectErr error) error {
	data, err := os.ReadFile(d.marker(w.ID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var pending pendingMutation
	if err = json.Unmarshal(data, &pending); err != nil {
		return err
	}
	confirmed := pending.Action == "delete" && isStatus(inspectErr, 404)
	if inspectErr == nil {
		switch pending.Action {
		case "create":
			confirmed = true
		case "start":
			confirmed = container.State.Running
		case "stop":
			confirmed = !container.State.Running
		case "update":
			// HostConfig 先于运行时更新，未知 update 只能由运维核对。
			confirmed = false
		}
	}
	if !confirmed {
		return fmt.Errorf("unconfirmed Docker %s; awaiting actual result or operator reconciliation", pending.Action)
	}
	return d.clearMutation(w.ID)
}

// mutate 在发出变更前落盘。Docker 不保证客户端断连能取消已接收的操作。
func (d *Docker) mutate(ctx context.Context, w Workload, action, method, path string, body, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.stateDir == "" {
		return errors.New("Docker mutation state directory is required")
	}
	if err := os.MkdirAll(d.stateDir, 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(d.marker(w.ID), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(pendingMutation{Action: action})
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = d.syncState(); err != nil {
		return err
	}
	// 修订取消只打断拉取/读取；已经发出的变更必须等待响应，超时保留持久标记。
	operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	err = d.json(operation, method, path, body, out)
	var status *dockerError
	definite := err == nil || (errors.As(err, &status) && status.status >= 400 && status.status < 500 && status.status != 408)
	if definite {
		if clearErr := d.clearMutation(w.ID); clearErr != nil {
			return clearErr
		}
	}
	return err
}
