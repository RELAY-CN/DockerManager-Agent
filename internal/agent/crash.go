package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const (
	crashWindow       = 5 * time.Minute
	crashStableWindow = 10 * time.Second
	crashRestartLimit = 5
)

var errCrashProtected = errors.New("container restart protection is active; issue a new workload revision after operator review")

type crashRecord struct {
	Revision      uint64    `json:"revision"`
	ContainerID   string    `json:"containerId"`
	RestartCount  int       `json:"restartCount"`
	StartedAt     string    `json:"startedAt"`
	WindowStarted time.Time `json:"windowStarted"`
	Restarts      int       `json:"restarts"`
	Protected     bool      `json:"protected"`
}

func (d *Docker) crashRecordPath(id string) string {
	return filepath.Join(d.stateDir, id+".crash")
}

func (d *Docker) readCrash(id string) (*crashRecord, error) {
	data, err := os.ReadFile(d.crashRecordPath(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record crashRecord
	if err = json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	if record.Revision == 0 || record.ContainerID == "" || record.RestartCount < 0 || record.Restarts < 0 || record.Restarts > crashRestartLimit || record.Protected != (record.Restarts == crashRestartLimit) || record.WindowStarted.IsZero() {
		return nil, errors.New("invalid container restart protection state")
	}
	return &record, nil
}

func (d *Docker) saveCrash(id string, record crashRecord) error {
	if err := os.MkdirAll(d.stateDir, 0700); err != nil {
		return err
	}
	temporary := d.crashRecordPath(id) + ".tmp"
	f, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(record)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(temporary, d.crashRecordPath(id)); err != nil {
		return err
	}
	return d.syncState()
}

func (d *Docker) clearCrash(id string) error {
	if err := os.Remove(d.crashRecordPath(id)); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return d.syncState()
}

func (d *Docker) crashProtected(w Workload) (bool, error) {
	record, err := d.readCrash(w.ID)
	if err != nil || record == nil {
		return false, err
	}
	if record.Revision > w.Revision {
		return false, errors.New("stale workload revision cannot replace newer restart protection state")
	}
	return record.Revision == w.Revision && record.Protected, nil
}

func (d *Docker) guardCrashes(ctx context.Context, w Workload, c inspection, current func() error) error {
	record, err := d.readCrash(w.ID)
	if err != nil {
		return err
	}
	now := time.Now()
	next, protected, err := observeCrash(record, w, c, now)
	if err != nil {
		return err
	}
	if record == nil || *record != next {
		// 先持久化保护状态，再停止容器，断电后仍禁止同一修订重建。
		if err = d.saveCrash(w.ID, next); err != nil {
			return err
		}
	}
	if !protected {
		return nil
	}
	if c.State.Running || c.State.Restarting {
		if err = current(); err != nil {
			return errors.Join(errCrashProtected, err)
		}
		if err = d.mutate(ctx, w, "stop", "POST", stopPath(w, c.ID), nil, nil); err != nil {
			return errors.Join(errCrashProtected, err)
		}
	}
	return fmt.Errorf("%w (exitCode=%d oomKilled=%t restartCount=%d)", errCrashProtected, c.State.ExitCode, c.State.OOMKilled, next.RestartCount)
}

func observeCrash(previous *crashRecord, w Workload, c inspection, now time.Time) (crashRecord, bool, error) {
	now = now.UTC()
	if c.ID == "" || c.RestartCount < 0 {
		return crashRecord{}, false, errors.New("invalid container identity or restart count")
	}
	baseline := func() crashRecord {
		return crashRecord{Revision: w.Revision, ContainerID: c.ID, RestartCount: c.RestartCount, StartedAt: c.State.StartedAt, WindowStarted: now}
	}
	if previous != nil && previous.Revision > w.Revision {
		return crashRecord{}, false, errors.New("stale workload revision cannot replace newer restart protection state")
	}
	if previous != nil && previous.Revision == w.Revision && previous.Protected {
		return *previous, true, nil
	}
	if previous == nil || previous.Revision < w.Revision || previous.ContainerID != c.ID ||
		now.Before(previous.WindowStarted) || c.RestartCount < previous.RestartCount {
		return baseline(), false, nil
	}
	next := *previous
	// Docker 只暴露累计值；两次观察间的增长无法按时间拆分，按同一批保守计数。
	delta := c.RestartCount - previous.RestartCount
	next.RestartCount = c.RestartCount
	next.StartedAt = c.State.StartedAt
	if now.Sub(previous.WindowStarted) >= crashWindow {
		next.Restarts = 0
	}
	// 首次观察到增量才开窗，空闲巡检既不切断下一轮计数，也不触发落盘。
	if next.Restarts == 0 && delta > 0 {
		next.WindowStarted = now
	}
	next.Restarts += min(delta, crashRestartLimit-next.Restarts)
	if started, err := time.Parse(time.RFC3339Nano, c.State.StartedAt); err == nil && c.gameRunning() && now.Sub(started) >= crashStableWindow {
		next.Restarts = 0
	}
	next.Protected = next.Restarts >= crashRestartLimit
	return next, next.Protected, nil
}
